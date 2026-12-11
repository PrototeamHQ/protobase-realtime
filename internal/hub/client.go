package hub

import (
	"encoding/json"
	"time"

	"github.com/PrototeamHQ/protobase-realtime/internal/config"
	"github.com/PrototeamHQ/protobase-realtime/internal/names"
	"github.com/PrototeamHQ/protobase-realtime/internal/phoenix"
)

// Fixed limits on the events an app lets through with allow_any, summed over all of a person's sockets.
const (
	AnyEventBytes = 4096
	anyPerSecond  = 10
	anyBurst      = 20
)

// Refusal codes for a client event, sent as the reply's reason.
const (
	RefusedReceiveOnly = "receive_only"
	RefusedNotAllowed  = "event_not_allowed"
	RefusedEvent       = "invalid_event"
	RefusedTooLarge    = "too_large"
	RefusedPayload     = "invalid_payload"
	RefusedNotJoined   = "not_joined"
	RefusedUnreachable = "unreachable"
	RefusedRate        = "rate_limited"
)

// rateKey names the limiter a client event spends from: the channel resource it was declared for ("" for a direct
// event) and its name. The zero key is the shared limiter of events let through by allow_any.
type rateKey struct {
	resource string
	event    string
}

// limits are what a client event is held to. event is nil for one let through by allow_any.
type limits struct {
	key       rateKey
	perSecond float64
	burst     int
	event     *config.Event
}

// accepts checks the payload against the declared event's schema.
func (l limits) accepts(payload json.RawMessage) bool {
	return l.event == nil || l.event.Accepts(payload)
}

// declaredOn returns the event declared for the channel's resource, or nil.
func declaredOn(events *config.ClientEvents, channel, event string) *config.Event {
	if events == nil {
		return nil
	}
	return events.OnChannel(channel, event)
}

// admitChannel admits an event on a channel against the events declared for the channel's resource.
func admitChannel(c *Conn, events *config.ClientEvents, channel, event string,
	payload json.RawMessage) (limits, string) {
	declared := declaredOn(events, channel, event)
	return admit(c, events, rateKey{resource: config.Resource(channel), event: event}, declared, payload)
}

// admitDirect admits a direct event against the app's direct events.
func (a *App) admitDirect(c *Conn, event string, payload json.RawMessage) (limits, string) {
	events := a.Config().ClientEvents
	var declared *config.Event
	if events != nil {
		declared = events.Direct(event)
	}
	return admit(c, events, rateKey{event: event}, declared, payload)
}

// admit checks what a client event's sender, name and payload size alone decide: it returns the limits the event is
// held to, or a refusal code. declared is the event's declaration where it is sent, or nil. The schema is checked
// only once the send is taken from the rate, so a flood of events costs no more than reading them.
func admit(c *Conn, events *config.ClientEvents, key rateKey, declared *config.Event,
	payload json.RawMessage) (limits, string) {
	if c.Anonymous {
		return limits{}, RefusedReceiveOnly
	}
	if !names.ValidEvent(key.event) {
		return limits{}, RefusedEvent
	}
	if declared == nil {
		return admitAny(events, payload)
	}
	if len(payload) > declared.MaxBytes {
		return limits{}, RefusedTooLarge
	}
	return limits{key: key, perSecond: declared.PerSecond, burst: declared.Burst, event: declared}, ""
}

func admitAny(events *config.ClientEvents, payload json.RawMessage) (limits, string) {
	if events == nil || !events.AllowAny {
		return limits{}, RefusedNotAllowed
	}
	if len(payload) > AnyEventBytes {
		return limits{}, RefusedTooLarge
	}
	return limits{perSecond: anyPerSecond, burst: anyBurst}, ""
}

// maxEventBytes is the largest payload the client events let a client send.
func maxEventBytes(events *config.ClientEvents) int {
	largest := 0
	if events == nil {
		return largest
	}
	if events.AllowAny {
		largest = AnyEventBytes
	}
	events.Declared(func(e *config.Event) {
		largest = max(largest, e.MaxBytes)
	})
	return largest
}

// sender names who sent a client event; User is empty for an anonymous session.
type sender struct {
	User       string `json:"user,omitempty"`
	Connection string `json:"connection"`
}

// envelope stamps a client event: the relay sets from, channel (for a channel event), to (for a direct event) and
// at; the client's payload is carried as is.
type envelope struct {
	From    sender          `json:"from"`
	Channel string          `json:"channel,omitempty"`
	To      string          `json:"to,omitempty"`
	At      int64           `json:"at"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

func encodeEvent(topic string, env envelope) []byte {
	body, err := json.Marshal(env)
	if err != nil {
		panic("hub: envelope: " + err.Error())
	}
	return phoenix.Encode(phoenix.Frame{Topic: topic, Event: names.ClientEvent, Payload: body})
}

// spend checks that the socket joined the topic and takes one send from the person's rate. Refused events count
// against the rate too.
func (a *App) spend(c *Conn, topic string, l limits, now time.Time) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := c.joined[topic]; !ok {
		return RefusedNotJoined
	}
	if has(c.receiveOnly, topic) {
		return RefusedReceiveOnly
	}
	if !a.people[c.User].allow(l, now) {
		return RefusedRate
	}
	return ""
}

// Relay delivers a channel event to the channel's other joined sockets, including the sender's other sockets, but
// not to people who blocked the sender. An event the app declared keeps its declaration, and on an open channel is
// also held to the channel's rate and the app's budget; any other event goes through on an open channel. It returns
// a refusal code, or "" once delivered.
func (a *App) Relay(c *Conn, channel, event string, payload json.RawMessage, now time.Time) string {
	cfg := a.Config()
	open := cfg.OpenChannels.Holds(channel)
	if declaredOn(cfg.ClientEvents, channel, event) == nil && open {
		return a.relayOpen(c, channel, event, payload, now)
	}
	// One snapshot of the app's configuration decides both the event's declaration and its limits.
	l, code := admitChannel(c, cfg.ClientEvents, channel, event, payload)
	if code != "" {
		return code
	}
	if code := a.spend(c, channel, l, now); code != "" {
		return code
	}
	if !l.accepts(payload) {
		return RefusedPayload
	}
	frame := encodeEvent(channel, envelope{From: sender{c.User, c.ID}, Channel: channel, At: now.UnixMilli(),
		Event: event, Payload: payload})
	a.mu.Lock()
	defer a.mu.Unlock()
	if open && !a.channelRate(channel, now).AllowN(now, 1) {
		return RefusedRate
	}
	return a.broadcast(c, channel, frame, open, now)
}

// broadcast queues a channel event on the channel's other joined sockets that take events from the sender. On an
// open channel, its delivery to all of them comes from the app's budget, or it reaches nobody. Called under the
// mutex.
func (a *App) broadcast(c *Conn, channel string, frame []byte, open bool, now time.Time) string {
	var to []*Conn
	for other := range a.byChannel[channel] {
		if other != c && a.accepts(other, c.User, false) {
			to = append(to, other)
		}
	}
	if open && !a.deliver(len(frame)*len(to), now) {
		return RefusedRate
	}
	for _, other := range to {
		other.sink.Send(frame)
	}
	return ""
}

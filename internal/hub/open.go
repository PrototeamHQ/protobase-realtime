package hub

import (
	"encoding/json"
	"time"

	"golang.org/x/time/rate"

	"github.com/PrototeamHQ/protobase-realtime/internal/config"
	"github.com/PrototeamHQ/protobase-realtime/internal/names"
)

// Fixed limits of open channels, near those of hosted realtime services.
const (
	// OpenEventBytes caps the payload of an event the app did not declare, on an open channel.
	OpenEventBytes = 256 << 10
	// channelPerSecond and channelBurst are how many events one open channel takes a second, summed over all its
	// senders.
	channelPerSecond = 100
	channelBurst     = 100
)

// OpenChannel reports whether the app opened a channel.
func (a *App) OpenChannel(channel string) bool {
	return a.Config().OpenChannels.Holds(channel)
}

// relayOpen delivers an event the app did not declare on an open channel, from a signed-in person or an anonymous
// session alike, to the channel's other joined sockets. The event is held to the channel's rate and the app's
// delivery budget, and refused as a whole when the budget cannot cover every socket it would reach.
func (a *App) relayOpen(c *Conn, channel, event string, payload json.RawMessage, now time.Time) string {
	if !names.ValidEvent(event) {
		return RefusedEvent
	}
	if len(payload) > OpenEventBytes {
		return RefusedTooLarge
	}
	if code := a.spendChannel(c, channel, now); code != "" {
		return code
	}
	frame := encodeEvent(channel, envelope{From: sender{c.User, c.ID}, Channel: channel, At: now.UnixMilli(),
		Event: event, Payload: payload})
	a.mu.Lock()
	defer a.mu.Unlock()
	var to []*Conn
	for other := range a.byChannel[channel] {
		if other != c && a.accepts(other, c.User, false) {
			to = append(to, other)
		}
	}
	if !a.deliver(len(frame)*len(to), now) {
		return RefusedRate
	}
	for _, other := range to {
		other.sink.Send(frame)
	}
	return ""
}

// spendChannel checks that the socket joined the channel and takes one send from the channel's rate.
func (a *App) spendChannel(c *Conn, channel string, now time.Time) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := c.joined[channel]; !ok {
		return RefusedNotJoined
	}
	if has(c.receiveOnly, channel) {
		return RefusedReceiveOnly
	}
	if !a.channelRate(channel).AllowN(now, 1) {
		return RefusedRate
	}
	return ""
}

// channelRate is an open channel's rate, kept while anyone is joined to it. Called under the mutex.
func (a *App) channelRate(channel string) *rate.Limiter {
	limiter := a.channelRates[channel]
	if limiter == nil {
		limiter = rate.NewLimiter(channelPerSecond, channelBurst)
		a.channelRates[channel] = limiter
	}
	return limiter
}

// deliver takes bytes from the app's delivery budget, all or nothing. Called under the mutex.
func (a *App) deliver(bytes int, now time.Time) bool {
	return a.delivery != nil && a.delivery.AllowN(now, bytes)
}

// setDelivery sizes the app's delivery budget to its open channels: a second's worth, refilled as it is spent. An
// unchanged budget keeps what it spent. Called under the mutex.
func (a *App) setDelivery(open *config.OpenChannels) {
	if open == nil {
		a.delivery = nil
		return
	}
	if a.delivery != nil && a.delivery.Burst() == open.BytesPerSecond {
		return
	}
	a.delivery = rate.NewLimiter(rate.Limit(open.BytesPerSecond), open.BytesPerSecond)
}

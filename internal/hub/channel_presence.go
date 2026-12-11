package hub

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/PrototeamHQ/protobase-realtime/internal/names"
	"github.com/PrototeamHQ/protobase-realtime/internal/phoenix"
)

// Fixed limits of presence on open channels.
const (
	// MaxPresenceBytes caps the payload a socket tracks.
	MaxPresenceBytes = 10 << 10
	// MaxPresenceKeyLen caps the key a socket's presence is listed under.
	MaxPresenceKeyLen = 128
	// MaxChannelPresences caps how many sockets are present on one channel at once.
	MaxChannelPresences = 1000
	// presenceOverhead is the most one presence adds to a state beyond its key, as JSON encodes it, and its meta.
	presenceOverhead = 14
	// stateOverhead is what a presence state's frame adds beyond its channel, as JSON encodes it, and its presences.
	stateOverhead = 32
)

// RefusedPresenceFull refuses a track on a channel where MaxChannelPresences sockets are present already, or whose
// presence state would grow past what the app's budget can deliver to one joining socket.
const RefusedPresenceFull = "too_many_presences"

// keyOfObjects lists the names every JavaScript object has: as a presence key, Phoenix clients would take one for a
// presence already listed, and fail on it.
var keyOfObjects = map[string]bool{"__proto__": true, "constructor": true, "toString": true, "toLocaleString": true,
	"valueOf": true, "hasOwnProperty": true, "isPrototypeOf": true, "propertyIsEnumerable": true,
	"__defineGetter__": true, "__defineSetter__": true, "__lookupGetter__": true, "__lookupSetter__": true}

// ValidPresenceKey accepts a key a join may list its presence under: empty for the socket's connection id, or at
// most MaxPresenceKeyLen bytes that are no name every JavaScript object has.
func ValidPresenceKey(key string) bool {
	return len(key) <= MaxPresenceKeyLen && !keyOfObjects[key]
}

var ErrRateLimited = errors.New("over the channel's or the app's limit")

// tracked is one socket's presence on a channel: the key it is listed under, the relay's ref for it and its meta,
// the client's payload with that ref as phx_ref.
type tracked struct {
	key  string
	ref  string
	meta json.RawMessage
}

// bytes bounds what the presence adds to its channel's state frame, at most one byte more than it does.
func (t *tracked) bytes() int { return len(quote(t.key)) + len(t.meta) + presenceOverhead }

// channelPresence is who is present on an open channel, one presence per tracking socket. bytes is what their keys
// and metas add up to, the size of the channel's presence state.
type channelPresence struct {
	tracked map[*Conn]*tracked
	bytes   int
}

// presenceList is presences grouped by key, as Phoenix Presence sends them.
type presenceList map[string]*presenceMetas

type presenceMetas struct {
	Metas []json.RawMessage `json:"metas"`
}

func (l presenceList) add(t *tracked) {
	if l[t.key] == nil {
		l[t.key] = &presenceMetas{}
	}
	l[t.key].Metas = append(l[t.key].Metas, t.meta)
}

// presenceDiff is a change of a channel's presence. Both lists are always sent, as Phoenix clients expect.
type presenceDiff struct {
	Joins  presenceList `json:"joins"`
	Leaves presenceList `json:"leaves"`
}

// stateBytes bounds the frame of a channel's presence state, so a join is never charged less than it is sent.
func stateBytes(channel string, present *channelPresence) int {
	size := len(quote(channel)) + stateOverhead
	if present != nil {
		size += present.bytes
	}
	return size
}

func encodePresence(channel, event string, body any) []byte {
	raw, err := json.Marshal(body)
	if err != nil {
		panic("hub: presence: " + err.Error())
	}
	return phoenix.Encode(phoenix.Frame{Topic: channel, Event: event, Payload: raw})
}

// JoinOpen joins a socket to an open channel its person belongs to and queues ok, the join's reply, then the
// channel's presence state, so no change of presence reaches the socket before the state. key is what the socket's
// own presence will be listed under, its connection id when empty. The state's size comes from the app's delivery
// budget, and a join the budget cannot cover is refused.
func (a *App) JoinOpen(c *Conn, channel string, ref *string, viewing []string, key string, ok []byte,
	now time.Time) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, member := c.allowed[channel]; !member {
		return ErrNotMember
	}
	if !a.deliver(stateBytes(channel, a.presences[channel]), now) {
		return ErrRateLimited
	}
	if key == "" {
		key = c.ID
	}
	a.enter(c, channel, &joined{ref: ref, interest: interestSet(viewing), hears: true, presenceKey: key})
	state := presenceList{}
	// enter may have ended an earlier presence of this socket, and with it the channel's.
	if present := a.presences[channel]; present != nil {
		for _, t := range present.tracked {
			state.add(t)
		}
	}
	c.sink.Send(ok)
	c.sink.Send(encodePresence(channel, names.PresenceState, state))
	return nil
}

// Track lists a socket's presence on an open channel it joined, or replaces it, and sends the change to every socket
// that hears the channel's presence, the tracking one included. meta is the client's JSON object, passed on with the
// relay's own phx_ref, and phx_ref_prev when it replaces a presence. A track takes one event from the channel's rate,
// and its delivery from the app's budget. It returns a refusal code, or "" once sent.
func (a *App) Track(c *Conn, channel string, meta json.RawMessage, now time.Time) string {
	if !a.OpenChannel(channel) {
		return RefusedNotAllowed
	}
	if len(meta) > MaxPresenceBytes {
		return RefusedTooLarge
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(meta, &fields) != nil || fields == nil {
		return RefusedPayload
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	// A socket that joined before a reload opened the channel never got its state: it joins again first.
	j, ok := c.joined[channel]
	if !ok || !j.hears {
		return RefusedNotJoined
	}
	if has(c.receiveOnly, channel) {
		return RefusedReceiveOnly
	}
	present := a.presences[channel]
	var earlier *tracked
	if present != nil {
		earlier = present.tracked[c]
	}
	if earlier == nil && present != nil && len(present.tracked) >= MaxChannelPresences {
		return RefusedPresenceFull
	}
	next := &tracked{key: j.presenceKey, ref: newID()}
	next.meta = withRefs(fields, next.ref, earlier)
	// The state must stay small enough for the budget to deliver it to a joining socket.
	grown := stateBytes(channel, present) + next.bytes()
	if earlier != nil {
		grown -= earlier.bytes()
	}
	if grown > a.budget() {
		return RefusedPresenceFull
	}
	if !a.channelRate(channel, now).AllowN(now, 1) {
		return RefusedRate
	}
	diff := presenceDiff{Joins: presenceList{}, Leaves: presenceList{}}
	diff.Joins.add(next)
	if earlier != nil {
		diff.Leaves.add(earlier)
	}
	frame := encodePresence(channel, names.PresenceDiff, diff)
	hearers := a.hearers(channel)
	if !a.deliver(len(frame)*len(hearers), now) {
		return RefusedRate
	}
	if present == nil {
		present = &channelPresence{tracked: map[*Conn]*tracked{}}
		a.presences[channel] = present
	}
	if earlier != nil {
		present.bytes -= earlier.bytes()
	}
	present.tracked[c] = next
	present.bytes += next.bytes()
	for _, h := range hearers {
		h.sink.Send(frame)
	}
	return ""
}

// withRefs encodes a meta: the client's fields with the relay's phx_ref, and phx_ref_prev naming the presence it
// replaces. Fields of those names from the client are dropped.
func withRefs(fields map[string]json.RawMessage, ref string, earlier *tracked) json.RawMessage {
	delete(fields, "phx_ref_prev")
	fields["phx_ref"] = quote(ref)
	if earlier != nil {
		fields["phx_ref_prev"] = quote(earlier.ref)
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		panic("hub: presence meta: " + err.Error())
	}
	return raw
}

// quote encodes a string as JSON does, inside a frame too.
func quote(s string) json.RawMessage {
	raw, _ := json.Marshal(s) // a string always encodes
	return raw
}

// Untrack takes a socket's presence off a channel; one not tracked changes nothing.
func (a *App) Untrack(c *Conn, channel string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.untrack(c, channel)
}

// untrack takes a socket's presence off a channel and sends the leave to every socket that hears the channel's
// presence. A leave is always sent, so the cleanup never waits on the budget; its delivery is owed instead. Called
// under the mutex.
func (a *App) untrack(c *Conn, channel string) {
	present := a.presences[channel]
	if present == nil || present.tracked[c] == nil {
		return
	}
	earlier := present.tracked[c]
	delete(present.tracked, c)
	present.bytes -= earlier.bytes()
	if len(present.tracked) == 0 {
		delete(a.presences, channel)
	}
	diff := presenceDiff{Joins: presenceList{}, Leaves: presenceList{}}
	diff.Leaves.add(earlier)
	frame := encodePresence(channel, names.PresenceDiff, diff)
	hearers := a.hearers(channel)
	a.owe(len(frame) * len(hearers))
	for _, h := range hearers {
		h.sink.Send(frame)
	}
}

// hearers are the sockets joined to a channel that got its presence state. Called under the mutex.
func (a *App) hearers(channel string) []*Conn {
	var out []*Conn
	for c := range a.byChannel[channel] {
		if c.joined[channel].hears {
			out = append(out, c)
		}
	}
	return out
}

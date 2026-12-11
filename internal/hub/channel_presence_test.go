package hub

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// frame is a decoded frame the relay sent.
type frame struct {
	joinRef, ref *string
	topic, event string
	payload      json.RawMessage
}

func decodeFrame(t *testing.T, raw string) frame {
	t.Helper()
	var parts []json.RawMessage
	if err := json.Unmarshal([]byte(raw), &parts); err != nil || len(parts) != 5 {
		t.Fatalf("not a frame: %s", raw)
	}
	var f frame
	_ = json.Unmarshal(parts[0], &f.joinRef)
	_ = json.Unmarshal(parts[1], &f.ref)
	_ = json.Unmarshal(parts[2], &f.topic)
	_ = json.Unmarshal(parts[3], &f.event)
	f.payload = parts[4]
	return f
}

// metas reads a presence list: each key's metas.
func metas(t *testing.T, raw json.RawMessage) map[string][]map[string]any {
	t.Helper()
	var list map[string]struct {
		Metas []map[string]any `json:"metas"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatalf("not a presence list: %s", raw)
	}
	out := map[string][]map[string]any{}
	for key, entry := range list {
		out[key] = entry.Metas
	}
	return out
}

type diff struct {
	Joins, Leaves json.RawMessage
}

func lastDiff(t *testing.T, sink *fakeSink) (joins, leaves map[string][]map[string]any) {
	t.Helper()
	f := decodeFrame(t, sink.frames[len(sink.frames)-1])
	if f.event != "presence_diff" {
		t.Fatalf("got %s", sink.frames[len(sink.frames)-1])
	}
	var d diff
	_ = json.Unmarshal(f.payload, &d)
	return metas(t, d.Joins), metas(t, d.Leaves)
}

func joinOpen(t *testing.T, a *App, c *Conn, channel, key string) {
	t.Helper()
	ref := "7"
	if err := a.JoinOpen(c, channel, &ref, nil, key, []byte("ok"), now); err != nil {
		t.Fatal(err)
	}
}

func TestJoiningAnOpenChannelRepliesThenSendsItsPresenceState(t *testing.T) {
	a := openApp(t, 1<<20)
	first, _ := connect(t, a, "u1", "s1", "sb:room")
	second, sink := connect(t, a, "u2", "s2", "sb:room")
	joinOpen(t, a, first, "sb:room", "u1")
	if got := a.Track(first, "sb:room", []byte(`{"name":"Ann","phx_ref":"forged"}`), now); got != "" {
		t.Fatalf("refused: %s", got)
	}
	joinOpen(t, a, second, "sb:room", "")
	if len(sink.frames) != 2 || sink.frames[0] != "ok" {
		t.Fatalf("got %v", sink.frames)
	}
	f := decodeFrame(t, sink.frames[1])
	if f.topic != "sb:room" || f.event != "presence_state" || f.joinRef != nil {
		t.Fatalf("got %s", sink.frames[1])
	}
	state := metas(t, f.payload)
	if len(state) != 1 || len(state["u1"]) != 1 || state["u1"][0]["name"] != "Ann" {
		t.Fatalf("state %s", f.payload)
	}
	if ref := state["u1"][0]["phx_ref"]; ref == "forged" || ref == "" {
		t.Fatalf("the relay did not set phx_ref: %s", f.payload)
	}
}

func TestAnEmptyChannelsStateIsAnEmptyObject(t *testing.T) {
	a := openApp(t, 1<<20)
	c, sink := connect(t, a, "u1", "s1", "sb:room")
	joinOpen(t, a, c, "sb:room", "")
	if sink.frames[1] != `[null,null,"sb:room","presence_state",{}]` {
		t.Fatalf("got %s", sink.frames[1])
	}
}

func TestTrackingSendsAJoinToEveryHearerAndATrackAgainReplacesIt(t *testing.T) {
	a := openApp(t, 1<<20)
	tracker, trackerSink := connect(t, a, "", "anon-1", "sb:room")
	listener, listenerSink := connect(t, a, "u2", "s2", "sb:room")
	joinOpen(t, a, tracker, "sb:room", "")
	joinOpen(t, a, listener, "sb:room", "")
	if got := a.Track(tracker, "sb:room", []byte(`{"status":"here"}`), now); got != "" {
		t.Fatalf("an anonymous session could not track: %s", got)
	}
	joins, leaves := lastDiff(t, listenerSink)
	first := joins[tracker.ID]
	if len(first) != 1 || first[0]["status"] != "here" || len(leaves) != 0 {
		t.Fatalf("joins %v, leaves %v", joins, leaves)
	}
	if mine, _ := lastDiff(t, trackerSink); len(mine[tracker.ID]) != 1 {
		t.Fatal("the tracking socket did not hear its own join")
	}
	a.Track(tracker, "sb:room", []byte(`{"status":"away"}`), now)
	joins, leaves = lastDiff(t, listenerSink)
	next := joins[tracker.ID][0]
	if next["status"] != "away" || next["phx_ref_prev"] != first[0]["phx_ref"] ||
		leaves[tracker.ID][0]["phx_ref"] != first[0]["phx_ref"] {
		t.Fatalf("joins %v, leaves %v", joins, leaves)
	}
	if n := len(a.presences["sb:room"].tracked); n != 1 {
		t.Fatalf("%d presences", n)
	}
}

func TestPresenceLeavesOnUntrackLeaveRemovalAndClose(t *testing.T) {
	leaving := map[string]func(a *App, c *Conn){
		"untrack": func(a *App, c *Conn) { a.Untrack(c, "sb:room") },
		"leave":   func(a *App, c *Conn) { a.Leave(c, "sb:room") },
		"removal": func(a *App, c *Conn) { a.RemoveFromChannel("sb:room", Target{Users: []string{"u1"}}) },
		"close":   func(a *App, c *Conn) { a.Unregister(c) },
		"rejoin":  func(a *App, c *Conn) { _ = a.JoinOpen(c, "sb:room", nil, nil, "", []byte("ok"), now) },
	}
	for name, leave := range leaving {
		a := openApp(t, 1<<20)
		tracker, _ := connect(t, a, "u1", "s1", "sb:room")
		listener, listenerSink := connect(t, a, "u2", "s2", "sb:room")
		joinOpen(t, a, tracker, "sb:room", "u1")
		joinOpen(t, a, listener, "sb:room", "")
		a.Track(tracker, "sb:room", []byte(`{}`), now)
		leave(a, tracker)
		joins, leaves := lastDiff(t, listenerSink)
		if len(joins) != 0 || len(leaves["u1"]) != 1 {
			t.Errorf("%s: joins %v, leaves %v", name, joins, leaves)
		}
		if len(a.presences) != 0 {
			t.Errorf("%s: kept %v", name, a.presences)
		}
	}
}

func TestOnlySocketsThatGotTheStateHearChanges(t *testing.T) {
	a := openApp(t, 1<<20)
	tracker, _ := connect(t, a, "u1", "s1", "sb:room")
	plain, plainSink := connect(t, a, "u2", "s2", "sb:room")
	joinOpen(t, a, tracker, "sb:room", "")
	join(t, a, plain, "sb:room")
	a.Track(tracker, "sb:room", []byte(`{}`), now)
	if len(plainSink.frames) != 0 {
		t.Fatalf("got %v", plainSink.frames)
	}
}

func TestTrackIsRefused(t *testing.T) {
	a := openApp(t, 1<<20)
	c, _ := connect(t, a, "u1", "s1", "sb:room", "rooms/1", "sb:other")
	joinOpen(t, a, c, "sb:room", "")
	join(t, a, c, "rooms/1")
	cases := []struct {
		channel, meta, want string
	}{
		{"rooms/1", `{}`, RefusedNotAllowed},
		{"sb:other", `{}`, RefusedNotJoined},
		{"sb:room", `{"a":"` + strings.Repeat("x", MaxPresenceBytes) + `"}`, RefusedTooLarge},
		{"sb:room", `[1]`, RefusedPayload},
	}
	for _, tc := range cases {
		if got := a.Track(c, tc.channel, []byte(tc.meta), now); got != tc.want {
			t.Errorf("%s %.20s: got %q, want %q", tc.channel, tc.meta, got, tc.want)
		}
	}
}

func TestAChannelHoldsAtMostMaxChannelPresences(t *testing.T) {
	a := openApp(t, 1<<30)
	present := &channelPresence{tracked: map[*Conn]*tracked{}}
	for range MaxChannelPresences {
		present.tracked[&Conn{}] = &tracked{}
	}
	a.presences["sb:room"] = present
	c, _ := connect(t, a, "u1", "s1", "sb:room")
	joinOpen(t, a, c, "sb:room", "")
	if got := a.Track(c, "sb:room", []byte(`{}`), now); got != RefusedPresenceFull {
		t.Fatalf("got %q", got)
	}
}

func TestTracksShareTheChannelsRate(t *testing.T) {
	a := openApp(t, 1<<30)
	c, _ := connect(t, a, "u1", "s1", "sb:room")
	joinOpen(t, a, c, "sb:room", "")
	for i := range channelBurst {
		if got := a.Track(c, "sb:room", []byte(`{}`), now); got != "" {
			t.Fatalf("track %d: %s", i, got)
		}
	}
	if got := a.Relay(c, "sb:room", "tick", []byte(`{}`), now); got != RefusedRate {
		t.Fatalf("an event over the channel's rate: %q", got)
	}
}

func TestTheStateOnJoinComesFromTheBudget(t *testing.T) {
	a := openApp(t, 2000)
	tracker, _ := connect(t, a, "u1", "s1", "sb:room")
	joiner, joinerSink := connect(t, a, "u2", "s2", "sb:room")
	joinOpen(t, a, tracker, "sb:room", "")
	a.Track(tracker, "sb:room", []byte(`{"bio":"`+strings.Repeat("x", 1200)+`"}`), now)
	if err := a.JoinOpen(joiner, "sb:room", nil, nil, "", []byte("ok"), now); err != ErrRateLimited {
		t.Fatalf("got %v", err)
	}
	if len(joinerSink.frames) != 0 || a.IsJoined(joiner, "sb:room") {
		t.Fatal("a refused join joined")
	}
}

func TestJoinOpenNeedsTheChannelInTheList(t *testing.T) {
	a := openApp(t, 1<<20)
	c, _ := connect(t, a, "u1", "s1")
	if err := a.JoinOpen(c, "sb:room", nil, nil, "", []byte("ok"), now); err != ErrNotMember {
		t.Fatalf("got %v", err)
	}
}

func TestAPresenceStateNeverOutgrowsTheBudget(t *testing.T) {
	a := openApp(t, 3000)
	first, _ := connect(t, a, "u1", "s1", "sb:room")
	second, _ := connect(t, a, "u2", "s2", "sb:room")
	bio := []byte(`{"bio":"` + strings.Repeat("x", 1500) + `"}`)
	// Each step waits a second, so the budget is full again.
	joinOpen(t, a, first, "sb:room", "")
	if got := a.Track(first, "sb:room", bio, now.Add(time.Second)); got != "" {
		t.Fatalf("refused: %s", got)
	}
	if err := a.JoinOpen(second, "sb:room", nil, nil, "", []byte("ok"), now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := a.Track(second, "sb:room", bio, now.Add(3*time.Second)); got != RefusedPresenceFull {
		t.Fatalf("a state past the budget: %q", got)
	}
	if got := a.Track(second, "sb:room", []byte(`{}`), now.Add(4*time.Second)); got != "" {
		t.Fatalf("a small presence: %q", got)
	}
}

func TestATrackNeedsAJoinThatGotTheState(t *testing.T) {
	a := openApp(t, 1<<20)
	c, _ := connect(t, a, "u1", "s1", "sb:room")
	// As a socket joined before a reload opened the channel.
	join(t, a, c, "sb:room")
	if got := a.Track(c, "sb:room", []byte(`{}`), now); got != RefusedNotJoined {
		t.Fatalf("got %q", got)
	}
}

func TestALeavesDeliveryIsPaidByTheNextDelivery(t *testing.T) {
	a := openApp(t, 1<<20)
	tracker, _ := connect(t, a, "u1", "s1", "sb:room")
	listener, listenerSink := connect(t, a, "u2", "s2", "sb:room")
	joinOpen(t, a, tracker, "sb:room", "")
	a.Track(tracker, "sb:room", []byte(`{}`), now)
	// The listener joins after the track, so the track paid nothing for its leave.
	joinOpen(t, a, listener, "sb:room", "")
	a.Untrack(tracker, "sb:room")
	leave := len(listenerSink.frames[len(listenerSink.frames)-1])
	if a.owed != 2*leave {
		t.Fatalf("owed %d, want %d", a.owed, 2*leave)
	}
	before := a.delivery.TokensAt(now)
	a.Relay(tracker, "sb:room", "wave", []byte(`{}`), now)
	wave := len(listenerSink.frames[len(listenerSink.frames)-1])
	if spent := before - a.delivery.TokensAt(now); int(spent) != 2*leave+wave || a.owed != 0 {
		t.Fatalf("spent %v, want %d; owed %d", spent, 2*leave+wave, a.owed)
	}
}

func TestPresenceKeysThatEveryObjectHasAreRefused(t *testing.T) {
	for _, key := range []string{"__proto__", "constructor", "toString", "hasOwnProperty", strings.Repeat("k", 129)} {
		if ValidPresenceKey(key) {
			t.Errorf("%.20s accepted", key)
		}
	}
	for _, key := range []string{"", "ann", "Constructor", strings.Repeat("k", 128)} {
		if !ValidPresenceKey(key) {
			t.Errorf("%.20s refused", key)
		}
	}
}

func TestTheStateBoundIsTheEncodedStateAndAComma(t *testing.T) {
	a := openApp(t, 1<<20)
	channel := "sb:<room&co>"
	tracker, _ := connect(t, a, "u1", "s1", channel)
	joiner, joinerSink := connect(t, a, "u2", "s2", channel)
	if err := a.JoinOpen(joiner, channel, nil, nil, "", []byte("ok"), now); err != nil {
		t.Fatal(err)
	}
	if empty := joinerSink.frames[1]; len(empty) != stateBytes(channel, nil) {
		t.Fatalf("bound %d for %s", stateBytes(channel, nil), empty)
	}
	joinOpen(t, a, tracker, channel, "<ann>")
	a.Track(tracker, channel, []byte(`{"name":"Ann & co"}`), now)
	bound := stateBytes(channel, a.presences[channel])
	if err := a.JoinOpen(joiner, channel, nil, nil, "", []byte("ok"), now); err != nil {
		t.Fatal(err)
	}
	if state := joinerSink.frames[len(joinerSink.frames)-1]; len(state)+1 != bound {
		t.Fatalf("bound %d for %s", bound, state)
	}
}

func TestALongKeyCountsAsEncoded(t *testing.T) {
	a := openApp(t, 600)
	c, _ := connect(t, a, "u1", "s1", "sb:room")
	joinOpen(t, a, c, "sb:room", strings.Repeat("k", MaxPresenceKeyLen))
	if got := a.Track(c, "sb:room", []byte(`{}`), now); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestALeavePastTheBudgetIsPaidInFull(t *testing.T) {
	a := openApp(t, 1000)
	tracker, _ := connect(t, a, "u1", "s1", "sb:room")
	joinOpen(t, a, tracker, "sb:room", "")
	a.Track(tracker, "sb:room", []byte(`{"bio":"`+strings.Repeat("x", 200)+`"}`), now)
	// Listeners join over time, so the track paid for none of them.
	var listenerSink *fakeSink
	for i := range 9 {
		var listener *Conn
		listener, listenerSink = connect(t, a, "u2", "s2", "sb:room")
		joined := now.Add(time.Duration(i+1) * time.Second)
		if err := a.JoinOpen(listener, "sb:room", nil, nil, "", []byte("ok"), joined); err != nil {
			t.Fatal(err)
		}
	}
	later := now.Add(10 * time.Second)
	a.Untrack(tracker, "sb:room")
	owed := 10 * len(listenerSink.frames[len(listenerSink.frames)-1])
	if a.owed != owed || owed <= 1000 {
		t.Fatalf("owed %d, want %d past the budget", a.owed, owed)
	}
	if got := a.Relay(tracker, "sb:room", "wave", []byte(`{}`), later); got != RefusedRate {
		t.Fatalf("a delivery while in debt: %q", got)
	}
	if left := a.delivery.TokensAt(later); int(left) != 1000-owed || a.owed != 0 {
		t.Fatalf("left %v, want %d; owed %d", left, 1000-owed, a.owed)
	}
}

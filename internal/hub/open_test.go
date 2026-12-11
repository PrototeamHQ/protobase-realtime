package hub

import (
	"strings"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-realtime/internal/config"
)

// openApp opens the channels starting with "sb:" with a delivery budget of budget bytes a second, and declares
// typing on conversations channels.
func openApp(t *testing.T, budget int) *App {
	t.Helper()
	return NewApp(config.App{ID: "a", ClientEvents: declared(t),
		OpenChannels: &config.OpenChannels{Prefixes: []string{"sb:", "conversations/"}, BytesPerSecond: budget},
		Limits:       config.Limits{Connections: 10, ChannelsPerTicket: 5, RequestBytes: 1024}}, nil)
}

func TestOpenChannelsCarryAnyEventAndOthersStayDeclared(t *testing.T) {
	a := openApp(t, 1<<20)
	sender, _ := connect(t, a, "u1", "s1", "sb:room", "rooms/1")
	other, otherSink := connect(t, a, "u2", "s2", "sb:room", "rooms/1")
	for _, c := range []*Conn{sender, other} {
		join(t, a, c, "sb:room")
		join(t, a, c, "rooms/1")
	}
	if got := a.Relay(sender, "sb:room", "cursor-pos", []byte(`{"x":1}`), at); got != "" {
		t.Fatalf("refused: %s", got)
	}
	if got := a.Relay(sender, "rooms/1", "cursor-pos", []byte(`{"x":1}`), at); got != RefusedNotAllowed {
		t.Fatalf("a channel the app did not open: %q", got)
	}
	if len(otherSink.frames) != 1 || !strings.HasPrefix(otherSink.frames[0], `[null,null,"sb:room","client_event",`) {
		t.Fatalf("got %v", otherSink.frames)
	}
}

func TestDeclaredEventsKeepTheirDeclarationOnOpenChannels(t *testing.T) {
	a := openApp(t, 1<<20)
	sender, _ := connect(t, a, "u1", "s1", "conversations/1")
	join(t, a, sender, "conversations/1")
	if got := a.Relay(sender, "conversations/1", "typing", []byte(`{"thread":7}`), at); got != RefusedPayload {
		t.Fatalf("got %q", got)
	}
	if got := a.Relay(sender, "conversations/1", "offer", []byte(`{"sdp":7}`), at); got != "" {
		t.Fatalf("an undeclared event: %q", got)
	}
}

func TestAnonymousSessionsSendOnOpenChannelsOnly(t *testing.T) {
	a := openApp(t, 1<<20)
	anon, _ := connect(t, a, "", "anon-1", "sb:room", "conversations/1")
	other, otherSink := connect(t, a, "u2", "s2", "sb:room")
	join(t, a, anon, "sb:room")
	join(t, a, anon, "conversations/1")
	join(t, a, other, "sb:room")
	if got := a.Relay(anon, "sb:room", "wave", []byte(`{}`), at); got != "" {
		t.Fatalf("refused: %s", got)
	}
	if !strings.Contains(otherSink.frames[0], `"from":{"connection":"`+anon.ID+`"}`) {
		t.Fatalf("got %s", otherSink.frames[0])
	}
	if got := a.Relay(anon, "conversations/1", "typing", []byte(`{"thread":"t"}`), at); got != RefusedReceiveOnly {
		t.Fatalf("a declared event from an anonymous session: %q", got)
	}
}

func TestOpenEventsAreBoundedInSize(t *testing.T) {
	a := openApp(t, 1<<20)
	sender, _ := connect(t, a, "u1", "s1", "sb:room")
	join(t, a, sender, "sb:room")
	large := []byte(`{"a":"` + strings.Repeat("x", OpenEventBytes) + `"}`)
	if got := a.Relay(sender, "sb:room", "big", large, at); got != RefusedTooLarge {
		t.Fatalf("got %q", got)
	}
	if got := a.Relay(sender, "sb:room", "phx_join", []byte(`{}`), at); got != RefusedEvent {
		t.Fatalf("a reserved name: %q", got)
	}
	if a.MaxEventBytes() != OpenEventBytes {
		t.Fatalf("the socket would read %d", a.MaxEventBytes())
	}
}

func TestAnOpenChannelsRateIsSharedByItsSenders(t *testing.T) {
	a := openApp(t, 1<<20)
	first, _ := connect(t, a, "u1", "s1", "sb:room", "sb:other")
	second, _ := connect(t, a, "u2", "s2", "sb:room")
	join(t, a, first, "sb:room")
	join(t, a, first, "sb:other")
	join(t, a, second, "sb:room")
	for i := range channelBurst {
		sender := first
		if i%2 == 1 {
			sender = second
		}
		if got := a.Relay(sender, "sb:room", "tick", []byte(`{}`), at); got != "" {
			t.Fatalf("send %d: %s", i, got)
		}
	}
	if got := a.Relay(second, "sb:room", "tick", []byte(`{}`), at); got != RefusedRate {
		t.Fatalf("over the channel's rate: %q", got)
	}
	if got := a.Relay(first, "sb:other", "tick", []byte(`{}`), at); got != "" {
		t.Fatalf("another channel was limited: %q", got)
	}
	if got := a.Relay(second, "sb:room", "tick", []byte(`{}`), at.Add(time.Second)); got != "" {
		t.Fatalf("the rate did not refill: %q", got)
	}
}

func TestTheDeliveryBudgetCountsEverySocketReached(t *testing.T) {
	a := openApp(t, 1000)
	sender, _ := connect(t, a, "u1", "s1", "sb:room")
	join(t, a, sender, "sb:room")
	var sinks []*fakeSink
	for _, user := range []string{"u2", "u3", "u4"} {
		c, sink := connect(t, a, user, user+"-session", "sb:room")
		join(t, a, c, "sb:room")
		sinks = append(sinks, sink)
	}
	// Each frame is about 200 bytes, so one send to three sockets fits the budget and a second does not.
	payload := []byte(`{"text":"` + strings.Repeat("x", 50) + `"}`)
	if got := a.Relay(sender, "sb:room", "say", payload, at); got != "" {
		t.Fatalf("refused: %s", got)
	}
	if got := a.Relay(sender, "sb:room", "say", payload, at); got != RefusedRate {
		t.Fatalf("over the budget: %q", got)
	}
	for _, sink := range sinks {
		if len(sink.frames) != 1 {
			t.Fatalf("a refused send was partly delivered: %v", sink.frames)
		}
	}
	if got := a.Relay(sender, "sb:room", "say", payload, at.Add(time.Second)); got != "" {
		t.Fatalf("the budget did not refill: %q", got)
	}
}

func TestOneAppsBudgetLeavesAnotherAppsAlone(t *testing.T) {
	spent, fresh := openApp(t, 300), openApp(t, 300)
	for _, a := range []*App{spent, fresh} {
		for _, user := range []string{"u1", "u2"} {
			c, _ := connect(t, a, user, user+"-session", "sb:room")
			join(t, a, c, "sb:room")
		}
	}
	var sender *Conn
	for c := range spent.byUser["u1"] {
		sender = c
	}
	if got := spent.Relay(sender, "sb:room", "say", []byte(`{"text":"`+strings.Repeat("x", 300)+`"}`), at); got != RefusedRate {
		t.Fatalf("over the budget: %q", got)
	}
	for c := range fresh.byUser["u1"] {
		sender = c
	}
	if got := fresh.Relay(sender, "sb:room", "say", []byte(`{}`), at); got != "" {
		t.Fatalf("the other app was limited: %q", got)
	}
}

func TestAnEmptyChannelKeepsItsSpentRateUntilItRefilled(t *testing.T) {
	a := openApp(t, 1<<20)
	c, _ := connect(t, a, "u1", "s1", "sb:room", "sb:hall")
	join(t, a, c, "sb:room")
	for range channelBurst {
		a.Relay(c, "sb:room", "tick", []byte(`{}`), at)
	}
	a.Leave(c, "sb:room")
	join(t, a, c, "sb:room")
	if got := a.Relay(c, "sb:room", "tick", []byte(`{}`), at); got != RefusedRate {
		t.Fatalf("joining again refilled the rate: %q", got)
	}
	a.Leave(c, "sb:room")
	// Once refilled, the next send on any channel drops it.
	join(t, a, c, "sb:hall")
	a.Relay(c, "sb:hall", "tick", []byte(`{}`), at.Add(2*time.Second))
	if _, kept := a.channelRates["sb:room"]; kept || len(a.channelRates) != 1 {
		t.Fatalf("kept %v", a.channelRates)
	}
}

func TestReloadResizesAndDropsTheBudget(t *testing.T) {
	cfg := *openApp(t, 100).Config()
	h := New([]config.App{cfg}, nil)
	a, _ := h.App("a")
	sender, _ := connect(t, a, "u1", "s1", "sb:room")
	other, _ := connect(t, a, "u2", "s2", "sb:room")
	join(t, a, sender, "sb:room")
	join(t, a, other, "sb:room")
	cfg.OpenChannels = &config.OpenChannels{Prefixes: []string{"sb:"}, BytesPerSecond: 1 << 20}
	h.Reload([]config.App{cfg}, nil)
	if got := a.Relay(sender, "sb:room", "say", []byte(`{"text":"`+strings.Repeat("x", 100)+`"}`), at); got != "" {
		t.Fatalf("the larger budget was not taken: %q", got)
	}
	cfg.OpenChannels = nil
	h.Reload([]config.App{cfg}, nil)
	if got := a.Relay(sender, "sb:room", "say", []byte(`{}`), at); got != RefusedNotAllowed {
		t.Fatalf("a channel the app closed again: %q", got)
	}
}

func TestAReceiveOnlyMemberHearsButNeverSends(t *testing.T) {
	a := openApp(t, 1<<20)
	reader, _ := connect(t, a, "", "anon-1")
	other, otherSink := connect(t, a, "u2", "s2", "sb:room", "conversations/1")
	a.AddToChannel("sb:room", Target{Sessions: []string{"anon-1"}}, true)
	a.AddToChannel("conversations/1", Target{Sessions: []string{"anon-1"}}, true)
	joinOpen(t, a, reader, "sb:room", "")
	joinOpen(t, a, reader, "conversations/1", "")
	joinOpen(t, a, other, "sb:room", "")
	refusals := map[string]string{
		"event": a.Relay(reader, "sb:room", "wave", []byte(`{}`), at),
		"track": a.Track(reader, "sb:room", []byte(`{}`), at),
		"open":  a.Relay(reader, "conversations/1", "offer", []byte(`{}`), at),
	}
	for name, got := range refusals {
		if got != RefusedReceiveOnly {
			t.Errorf("%s: got %q", name, got)
		}
	}
	if len(otherSink.frames) != 2 {
		t.Fatalf("a refused send arrived: %v", otherSink.frames)
	}
	a.AddToChannel("sb:room", Target{Sessions: []string{"anon-1"}}, false)
	if got := a.Relay(reader, "sb:room", "wave", []byte(`{}`), at); got != "" {
		t.Fatalf("adding again with send did not let it send: %q", got)
	}
}

func TestAReceiveOnlyPersonSendsNoDeclaredEvent(t *testing.T) {
	a := testApp("a", declared(t))
	c, _ := connect(t, a, "u1", "s1")
	a.AddToChannel("conversations/1", Target{Users: []string{"u1"}}, true)
	join(t, a, c, "conversations/1")
	if got := a.Relay(c, "conversations/1", "typing", []byte(`{"thread":"t"}`), at); got != RefusedReceiveOnly {
		t.Fatalf("got %q", got)
	}
	a.RemoveFromChannel("conversations/1", Target{Users: []string{"u1"}})
	a.AddToChannel("conversations/1", Target{Users: []string{"u1"}}, false)
	join(t, a, c, "conversations/1")
	if got := a.Relay(c, "conversations/1", "typing", []byte(`{"thread":"t"}`), at); got != "" {
		t.Fatalf("a removal kept the channel receive-only: %q", got)
	}
}

func TestDeclaredEventsOnOpenChannelsAreHeldToTheChannelAndTheBudget(t *testing.T) {
	a := openApp(t, 1<<20)
	sender, _ := connect(t, a, "u1", "s1", "conversations/1")
	other, _ := connect(t, a, "u2", "s2", "conversations/1")
	join(t, a, sender, "conversations/1")
	join(t, a, other, "conversations/1")
	for range channelBurst {
		a.Relay(other, "conversations/1", "offer", []byte(`{}`), at)
	}
	if got := a.Relay(sender, "conversations/1", "typing", []byte(`{"thread":"t"}`), at); got != RefusedRate {
		t.Fatalf("over the channel's rate: %q", got)
	}

	small := openApp(t, 100)
	sender, _ = connect(t, small, "u1", "s1", "conversations/1")
	other, otherSink := connect(t, small, "u2", "s2", "conversations/1")
	join(t, small, sender, "conversations/1")
	join(t, small, other, "conversations/1")
	if got := small.Relay(sender, "conversations/1", "typing", []byte(`{"thread":"t"}`), at); got != RefusedRate {
		t.Fatalf("over the budget: %q", got)
	}
	if len(otherSink.frames) != 0 {
		t.Fatalf("got %v", otherSink.frames)
	}
}

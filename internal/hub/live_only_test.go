package hub

import (
	"fmt"
	"testing"

	"github.com/PrototeamHQ/protobase-realtime/internal/ticket"
)

func connectLiveOnly(t *testing.T, a *App, user, session string) (*Conn, *fakeSink) {
	t.Helper()
	sink := &fakeSink{}
	c, err := a.Register(ticket.Ticket{App: a.Config().ID, User: user, Session: session, LiveOnly: true}, sink, now)
	if err != nil {
		t.Fatal(err)
	}
	return c, sink
}

func TestLiveOnlySocketLeavesPresenceUntouched(t *testing.T) {
	log := &presenceLog{}
	a := NewApp(*testApp("a", nil).Config(), log)
	c, _ := connectLiveOnly(t, a, "u1", "s1")
	if a.JoinRelay(c, nil) != ErrReceiveOnly {
		t.Fatal("a live-only socket joined the relay topic")
	}
	a.SetAway(c, true)
	a.Unregister(c)
	if len(*log) != 0 {
		t.Fatalf("presence heard %v", *log)
	}
}

func TestLiveOnlySocketIsHeldBySessionOnly(t *testing.T) {
	a := testApp("a", allowAny)
	c, sink := connectLiveOnly(t, a, "u1", "s1")
	device, _ := connect(t, a, "u1", "s2", "room")
	joinRelay(t, a, device)
	if n := a.AddToChannel("room", Target{Users: []string{"u1"}, Sessions: []string{"s1"}}, false); n != 1 {
		t.Fatalf("channels/add reached %d sockets", n)
	}
	if a.Join(c, "room", nil, nil) != ErrNotMember {
		t.Fatal("a live-only socket joined a channel")
	}
	if a.SetRules("u1", ticket.Rules{}) != 1 {
		t.Fatal("people/rules counted the live-only socket")
	}
	if a.CloseSession("s1", now) != 1 || sink.closed == "" {
		t.Fatal("sessions/close missed the live-only socket")
	}
	a.Unregister(c)
	if fmt.Sprint(len(a.byUser["u1"]), len(a.people)) != "1 1" {
		t.Fatalf("unregistering touched the person: %v, %v", a.byUser, a.people)
	}
}

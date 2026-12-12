package socket

import (
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-realtime/internal/config"
	"github.com/PrototeamHQ/protobase-realtime/internal/hub"
	"github.com/PrototeamHQ/protobase-realtime/internal/ticket"
)

// newLiveOnlySession is u1's live-only socket of session s1, in an app that lets any event through and opens rooms:.
func newLiveOnlySession(t *testing.T) *session {
	t.Helper()
	app := hub.NewApp(config.App{ID: "a", TicketKeys: []string{liveTicketKey},
		ClientEvents: &config.ClientEvents{AllowAny: true},
		OpenChannels: &config.OpenChannels{Prefixes: []string{"rooms:"}, BytesPerSecond: 1 << 20},
		Limits:       config.Limits{Connections: 10, ChannelsPerTicket: 5, RequestBytes: 1024}}, nil)
	out := newSink(func() {})
	conn, err := app.Register(ticket.Ticket{App: "a", User: "u1", Session: "s1", LiveOnly: true}, out, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	// Even a channel the app adds by session stays out of its reach.
	app.AddToChannel("room", hub.Target{Sessions: []string{"s1"}}, false)
	app.AddToChannel("rooms:1", hub.Target{Sessions: []string{"s1"}}, false)
	return &session{app: app, conn: conn, out: out, now: func() time.Time { return time.Unix(100, 0) },
		live: newLiveTopics(out)}
}

func TestLiveOnlySocketRefusesAllButHeartbeatsAndLiveTopics(t *testing.T) {
	s := newLiveOnlySession(t)
	refused := func(ref, topic string) string {
		return `["1","` + ref + `","` + topic + `","phx_reply",{"response":{"reason":"live_only"},"status":"error"}]`
	}
	steps := []struct{ send, want string }{
		{`[null,"1","phoenix","heartbeat",{}]`, `[null,"1","phoenix","phx_reply",{"response":{},"status":"ok"}]`},
		{`["1","2","phoenix","other",{}]`, refused("2", "phoenix")},
		{`["1","3","room","phx_join",{}]`, refused("3", "room")},
		{`["1","4","rooms:1","phx_join",{}]`, refused("4", "rooms:1")},
		{`["1","5","rooms:1","presence_track",{}]`, refused("5", "rooms:1")},
		{`["1","6","room","typing",{}]`, refused("6", "room")},
		{`["1","7","room","phx_leave",{}]`, refused("7", "room")},
		{`["1","8","relay","phx_join",{}]`, refused("8", "relay")},
		{`["1","9","relay","presence",{"status":"away"}]`, refused("9", "relay")},
		{`["1","10","relay","ring",{"to":"u1","payload":{}}]`, refused("10", "relay")},
		{`["1","11","live:q1","typing",{}]`, refused("11", "live:q1")},
	}
	for _, step := range steps {
		if got := exchange(t, s, step.send); got != step.want {
			t.Errorf("%s:\n got %s\nwant %s", step.send, got, step.want)
		}
	}
}

func TestLiveOnlySocketJoinsLiveTopicsWithItsOwnTokens(t *testing.T) {
	s := newLiveOnlySession(t)
	mine := sealLive(t, map[string]any{"iss": "a", "sub": "u1", "sid": "s1", "exp": 200})
	otherSession := sealLive(t, map[string]any{"iss": "a", "sub": "u1", "sid": "s2", "exp": 200})
	if got := exchange(t, s, `["1","1","live:q1","phx_join",{"live":"`+otherSession+`"}]`); got != liveReply("invalid_live_token") {
		t.Fatalf("another session's token: got %s", got)
	}
	// The app names no changes service, so a token for this socket gets as far as registering.
	if got := exchange(t, s, `["1","1","live:q1","phx_join",{"live":"`+mine+`"}]`); got != liveReply("changes_unavailable") {
		t.Fatalf("its own token: got %s", got)
	}
	want := `["1","2","live:q1","phx_reply",{"response":{"reason":"unmatched topic"},"status":"error"}]`
	if got := exchange(t, s, `["1","2","live:q1","phx_leave",{}]`); got != want {
		t.Fatalf("leave: got %s", got)
	}
}

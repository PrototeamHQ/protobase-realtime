package tests

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/PrototeamHQ/protobase-realtime/internal/changes/changestest"
	"github.com/PrototeamHQ/protobase-realtime/internal/config"
	"github.com/PrototeamHQ/protobase-realtime/internal/presence"
)

var liveOnly = jwt.MapClaims{"live_only": true}

func TestALiveOnlySocketFollowsALiveQuery(t *testing.T) {
	svc := changestest.Start(t, "register-snapshot")
	rec := svc.Session()
	srv := startLive(t, svc)
	c := dial(t, srv, issueWith(t, shop, person{user: "u1", session: "s-r1"}, liveOnly))
	c.joinLive("live:messages", liveToken(t, shop, rec.Register(t, 0), "u1", inAnHour()), "", joined("live:messages"))
	svc.Play(0, 3)
	c.change("live:messages", rec, 1, "r1")
	c.change("live:messages", rec, 2, "r1")
}

func TestALiveOnlySocketIsNeverPresent(t *testing.T) {
	app := &appPresence{}
	appSrv := httptest.NewServer(app)
	t.Cleanup(appSrv.Close)
	var skew atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	srv, r := startWith(t, &config.Presence{URL: appSrv.URL, Key: presenceKey, GraceSeconds: 5}, now)
	report := func() []string {
		t.Helper()
		skew.Add(int64(presence.Debounce))
		if err := r.Reporter(appA.id).Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		return app.take()
	}

	backend := dial(t, srv, issueWith(t, appA, person{user: "u1", session: "s1"}, liveOnly))
	backend.send(`["1","1","relay","phx_join",{}]`)
	if got := backend.read(); got != `["1","1","relay","phx_reply",{"response":{"reason":"live_only"},"status":"error"}]` {
		t.Fatalf("got %s", got)
	}
	if got := report(); len(got) != 0 {
		t.Fatalf("a live-only socket reported %v", got)
	}
	// u1's own device is reported as always, so the reports above did run.
	connect(t, srv, appA, person{user: "u1", session: "s2"})
	if got := report(); len(got) != 1 || got[0] != "u1:online" {
		t.Fatalf("got %v", got)
	}
	backend.ws.CloseNow()
	waitConnections(t, r.Hub, 1)
	if got := report(); len(got) != 0 {
		t.Fatalf("closing a live-only socket reported %v", got)
	}
}

func TestALiveOnlyTicketWithChannelsIsRefused(t *testing.T) {
	srv := start(t)
	ticket := issueWith(t, appA, person{user: "u1", session: "s1", channels: []string{"room"}}, liveOnly)
	if got := handshake(t, socketURL(srv, ticket), nil); got != 401 {
		t.Fatalf("got %d", got)
	}
}

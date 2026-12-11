package tests

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-realtime/internal/config"
	"github.com/PrototeamHQ/protobase-realtime/internal/errreport"
	"github.com/PrototeamHQ/protobase-realtime/internal/server"
)

// startOpen serves app a from an apps file that opens the channels starting with "sb:" and declares no client event.
func startOpen(t *testing.T) *httptest.Server {
	t.Helper()
	apps, err := config.Parse([]byte(`{"apps":[{"id":"` + appA.id + `","api_keys":["` + appA.apiKey + `"],` +
		`"ticket_keys":["` + appA.ticketKey + `"],"open_channels":{"prefixes":["sb:"],"bytes_per_second":10485760},` +
		`"limits":{"connections":50,"channels_per_ticket":10,"request_bytes":4096}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	r := server.New(apps, time.Now, errreport.Off())
	srv := httptest.NewServer(r.Handler)
	t.Cleanup(func() {
		r.Hub.CloseAll()
		srv.Close()
	})
	return srv
}

// joinOpen joins an open channel, which answers with its presence state after the reply.
func (c *client) joinOpen(topic string) {
	c.t.Helper()
	c.join(topic)
	if got := c.read(); !strings.HasPrefix(got, `[null,null,"`+topic+`","presence_state",`) {
		c.t.Fatalf("join %s: %s", topic, got)
	}
}

func TestAnOpenChannelCarriesAnyEventFromAnAnonymousSession(t *testing.T) {
	srv := startOpen(t)
	anon := connect(t, srv, appA, person{"", "anon-1", nil})
	other := connect(t, srv, appA, person{"u2", "s2", []string{"sb:room", "room"}})
	command(t, srv, appA, "/channels/add", `{"channel":"sb:room","sessions":["anon-1"]}`)
	anon.joinOpen("sb:room")
	other.joinOpen("sb:room")
	other.join("room")

	// Larger than any declared event may be, within an open channel's limit.
	large := strings.Repeat("x", 100_000)
	anon.send(`["1","2","sb:room","cursor-pos",{"x":"` + large + `"}]`)
	if got := anon.read(); !strings.Contains(got, `"status":"ok"`) {
		t.Fatalf("got %s", got)
	}
	got := other.read()
	if !strings.HasPrefix(got, `[null,null,"sb:room","client_event",{"from":{"connection":"`) ||
		!strings.Contains(got, `"event":"cursor-pos"`) || !strings.Contains(got, large) {
		t.Fatalf("other got %.200s", got)
	}
	other.send(`["1","3","room","cursor-pos",{}]`)
	if got := other.read(); !strings.Contains(got, `"reason":"event_not_allowed"`) {
		t.Fatalf("a channel the app did not open: %s", got)
	}
}

// Phoenix's own Presence, from the stock JavaScript client, follows an open channel's presence state and changes.
func TestPhoenixPresenceFollowsAnOpenChannel(t *testing.T) {
	srv := startOpen(t)
	endpoint := "ws" + strings.TrimPrefix(srv.URL, "http") + "/socket"
	cmd, next := runNode(t, "phoenixjs/presence.mjs", endpoint,
		issue(t, appA, person{"u1", "s1", []string{"sb:room"}}), issue(t, appA, person{"", "anon-2", []string{"sb:room"}}))
	if s := next(); s.Step != "sync" || string(s.Detail) != `[{"key":"ann","names":["Ann"]}]` {
		t.Fatalf("got %+v", s)
	}
	if s := next(); s.Step != "sync" || string(s.Detail) != `[]` {
		t.Fatalf("the tracker's close: %+v", s)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestAClosedSocketsPresenceLeavesItsChannel(t *testing.T) {
	srv := startOpen(t)
	tracker := connect(t, srv, appA, person{"u1", "s1", []string{"sb:room"}})
	listener := connect(t, srv, appA, person{"u2", "s2", []string{"sb:room"}})
	tracker.send(`["1","1","sb:room","phx_join",{"presence":{"key":"ann"}}]`)
	tracker.read()
	tracker.read()
	listener.joinOpen("sb:room")
	tracker.send(`["1","2","sb:room","presence_track",{"name":"Ann"}]`)
	if got := listener.read(); !strings.HasPrefix(got, `[null,null,"sb:room","presence_diff",{"joins":{"ann":{"metas":[{"name":"Ann","phx_ref":"`) ||
		!strings.HasSuffix(got, `"}]}},"leaves":{}}]`) {
		t.Fatalf("got %s", got)
	}
	tracker.ws.CloseNow()
	if got := listener.read(); !strings.HasPrefix(got, `[null,null,"sb:room","presence_diff",{"joins":{},"leaves":{"ann":`) {
		t.Fatalf("got %s", got)
	}
}

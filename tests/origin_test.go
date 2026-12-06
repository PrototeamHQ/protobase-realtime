package tests

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-realtime/internal/config"
	"github.com/PrototeamHQ/protobase-realtime/internal/errreport"
	"github.com/PrototeamHQ/protobase-realtime/internal/server"
)

// sseStatus is the status of a server-sent events connection from a page on origin.
func sseStatus(t *testing.T, srv *httptest.Server, ticket, origin string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/socket/sse?vsn=2.0.0&ticket="+ticket, nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Origin", origin)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}

// One relay answering under several apps' hosts: a page on the host the request names passes only when its app
// lists that host, so a page on one app's host cannot use another app's ticket.
func TestThePagesOfTheRelaysOwnHostPassOnlyByTheAppsOrigins(t *testing.T) {
	srv := start(t)
	own := srv.URL
	if status := handshake(t, socketURL(srv, issue(t, appA, person{"u1", "s1", nil})), http.Header{"Origin": {own}}); status != http.StatusForbidden {
		t.Fatalf("websocket from the relay's own host: %d", status)
	}
	if status := sseStatus(t, srv, issue(t, appA, person{"u1", "s2", nil}), own); status != http.StatusForbidden {
		t.Fatalf("server-sent events from the relay's own host: %d", status)
	}
}

// protobase dev runs a relay of its own on 127.0.0.1 for one app, whose origins are the dev server's address: its
// pages connect across origins, from the dev server to the relay's port.
func TestADevServersPagesReachARelayOnAnotherPort(t *testing.T) {
	const devServer = "http://localhost:5173"
	app := testApp{"chat", "dev-api-key-0123456789abcdefghijk", "dev-ticket-key-0123456789abcdefgh"}
	r := server.New([]config.App{{ID: app.id, APIKeys: []string{app.apiKey}, TicketKeys: []string{app.ticketKey},
		Origins: []string{devServer},
		Limits:  config.Limits{Connections: 1000, ChannelsPerTicket: 200, RequestBytes: 1024 * 1024}}}, time.Now, errreport.Off())
	srv := httptest.NewServer(r.Handler)
	t.Cleanup(func() {
		r.Hub.CloseAll()
		srv.Close()
	})
	if status := handshake(t, socketURL(srv, issue(t, app, person{"u1", "s1", nil})), http.Header{"Origin": {devServer}}); status != http.StatusSwitchingProtocols {
		t.Fatalf("websocket from the dev server: %d", status)
	}
	if status := sseStatus(t, srv, issue(t, app, person{"u1", "s2", nil}), devServer); status != http.StatusOK {
		t.Fatalf("server-sent events from the dev server: %d", status)
	}
	if status := handshake(t, socketURL(srv, issue(t, app, person{"u1", "s3", nil})), http.Header{"Origin": {"http://localhost:5174"}}); status != http.StatusForbidden {
		t.Fatalf("websocket from another local port: %d", status)
	}
}

package api

import (
	"net/http"

	"github.com/PrototeamHQ/protobase-realtime/internal/hub"
)

// membersRequest names a channel and the people or sessions to add or remove. Send false adds them receive-only.
type membersRequest struct {
	Channel  string   `json:"channel"`
	Users    []string `json:"users"`
	Sessions []string `json:"sessions"`
	Send     *bool    `json:"send"`
}

func (r membersRequest) target() hub.Target {
	return hub.Target{Users: r.Users, Sessions: r.Sessions}
}

func addToChannel(app *hub.App, r membersRequest) int {
	return app.AddToChannel(r.Channel, r.target(), r.Send != nil && !*r.Send)
}

func removeFromChannel(app *hub.App, r membersRequest) int {
	return app.RemoveFromChannel(r.Channel, r.target())
}

// members adds people to a channel or removes them, on the sockets they have open now. Tickets issued later carry
// the app's own channel list.
type members struct {
	hub    *hub.Hub
	change func(app *hub.App, r membersRequest) int
}

func (h *members) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	app, ok := authorize(h.hub, r)
	if !ok {
		refuse(w, http.StatusUnauthorized, "unauthorized", "unknown app or API key")
		return
	}
	var req membersRequest
	if !decode(w, r, app.Config().Limits.RequestBytes, &req) {
		return
	}
	if !validChannel(req.Channel) {
		refuse(w, http.StatusBadRequest, "invalid_request", channelRule)
		return
	}
	n := h.change(app, req)
	respond(w, http.StatusOK, sockets{Sockets: n})
}

package socket

import (
	"encoding/json"
	"errors"

	"github.com/PrototeamHQ/protobase-realtime/internal/hub"
	"github.com/PrototeamHQ/protobase-realtime/internal/phoenix"
)

// openJoin is what a join of an open channel may say: what the socket views, and the key its presence is listed
// under.
type openJoin struct {
	Viewing  []string `json:"viewing"`
	Presence *struct {
		Key string `json:"key"`
	} `json:"presence"`
}

func (s *session) joinOpen(f phoenix.Frame) {
	var in openJoin
	if json.Unmarshal(f.Payload, &in) != nil || !hub.ValidInterest(in.Viewing) {
		s.out.Send(phoenix.Refuse(f, "invalid_interest"))
		return
	}
	key := ""
	if in.Presence != nil {
		key = in.Presence.Key
	}
	if len(key) > hub.MaxPresenceKeyLen {
		s.out.Send(phoenix.Refuse(f, "invalid_presence_key"))
		return
	}
	err := s.app.JoinOpen(s.conn, f.Topic, f.JoinRef, in.Viewing, key, phoenix.Ok(f), s.now())
	if errors.Is(err, hub.ErrRateLimited) {
		s.out.Send(phoenix.Refuse(f, hub.RefusedRate))
		return
	}
	if err != nil {
		s.out.Send(phoenix.Refuse(f, "unauthorized"))
	}
}

func (s *session) track(f phoenix.Frame) {
	if code := s.app.Track(s.conn, f.Topic, f.Payload, s.now()); code != "" {
		s.out.Send(phoenix.Refuse(f, code))
		return
	}
	s.out.Send(phoenix.Ok(f))
}

func (s *session) untrack(f phoenix.Frame) {
	s.app.Untrack(s.conn, f.Topic)
	s.out.Send(phoenix.Ok(f))
}

package socket

import (
	"github.com/PrototeamHQ/protobase-realtime/internal/names"
	"github.com/PrototeamHQ/protobase-realtime/internal/phoenix"
)

// refusedLiveOnly answers every frame a live-only socket may not send.
const refusedLiveOnly = "live_only"

// liveOnlyAllows reports whether a live-only socket may send a frame: a heartbeat, or a join or leave of a live topic.
func liveOnlyAllows(f phoenix.Frame) bool {
	if f.Topic == phoenix.SystemTopic {
		return f.Event == phoenix.Heartbeat
	}
	return names.LiveTopic(f.Topic) && (f.Event == phoenix.Join || f.Event == phoenix.Leave)
}

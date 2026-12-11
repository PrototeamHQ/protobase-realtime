package config

import (
	"fmt"
	"strings"
)

// maxPrefixLen is the longest channel name, so a longer prefix could never match.
const maxPrefixLen = 256

// OpenChannels opens the channels whose names start with one of Prefixes: their joined sockets, anonymous sessions
// included, may send any event and keep per-channel presence. BytesPerSecond is what these channels may deliver for
// the app each second, a payload's size times the sockets it reaches, so one app's open channels cannot starve the
// others.
type OpenChannels struct {
	Prefixes       []string `json:"prefixes"`
	BytesPerSecond int      `json:"bytes_per_second"`
}

// Holds reports whether a channel is open. A nil OpenChannels opens none.
func (o *OpenChannels) Holds(channel string) bool {
	if o == nil {
		return false
	}
	for _, prefix := range o.Prefixes {
		if strings.HasPrefix(channel, prefix) {
			return true
		}
	}
	return false
}

func validateOpenChannels(o *OpenChannels) error {
	if len(o.Prefixes) == 0 {
		return fmt.Errorf("open_channels.prefixes lists no prefix")
	}
	for _, prefix := range o.Prefixes {
		if prefix == "" || len(prefix) > maxPrefixLen {
			return fmt.Errorf("open_channels.prefixes must each be 1 to %d bytes", maxPrefixLen)
		}
	}
	if o.BytesPerSecond <= 0 {
		return fmt.Errorf("open_channels.bytes_per_second must be positive")
	}
	return nil
}

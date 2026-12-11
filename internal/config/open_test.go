package config

import (
	"strings"
	"testing"
)

func TestParseReadsOpenChannels(t *testing.T) {
	apps, err := Parse([]byte(`{"apps":[` + appJSON("chat",
		`,"open_channels":{"prefixes":["sb:","sb-private:"],"bytes_per_second":1048576}`) + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	open := apps[0].OpenChannels
	if open.BytesPerSecond != 1048576 {
		t.Fatalf("got %+v", open)
	}
	for channel, want := range map[string]bool{"sb:room": true, "sb-private:room": true, "room": false, "sb": false} {
		if open.Holds(channel) != want {
			t.Errorf("%s: open is %v", channel, !want)
		}
	}
}

func TestNoOpenChannelsHoldsNone(t *testing.T) {
	var open *OpenChannels
	if open.Holds("sb:room") {
		t.Fatal("an app without open channels opened one")
	}
}

func TestParseRefusesOpenChannels(t *testing.T) {
	cases := map[string]string{
		"no prefixes":  `{"bytes_per_second":1}`,
		"empty prefix": `{"prefixes":[""],"bytes_per_second":1}`,
		"long prefix":  `{"prefixes":["` + strings.Repeat("a", 257) + `"],"bytes_per_second":1}`,
		"no budget":    `{"prefixes":["sb:"]}`,
	}
	for name, open := range cases {
		if _, err := Parse([]byte(`{"apps":[` + appJSON("chat", `,"open_channels":`+open) + `]}`)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

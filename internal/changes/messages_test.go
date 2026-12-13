package changes

import (
	"encoding/json"
	"testing"
)

func TestARegisterCarriesTheTokensAccessOnlyWhenItHasOne(t *testing.T) {
	start := Start{Subs: json.RawMessage(`[{"resource":"messages"}]`), Anonymous: true, Cursor: "c1"}
	want := `{"type":"register","app":"shop","id":"r1","sid":"","anonymous":true,"subs":[{"resource":"messages"}],` +
		`"cursor":"c1"}`
	if got := string(registerMessage("shop", "r1", start)); got != want {
		t.Fatalf("got %s\nwant %s", got, want)
	}
	start.Access = "rules-3f9a"
	want = `{"type":"register","app":"shop","id":"r1","sid":"","anonymous":true,"subs":[{"resource":"messages"}],` +
		`"cursor":"c1","access":"rules-3f9a"}`
	if got := string(registerMessage("shop", "r1", start)); got != want {
		t.Fatalf("got %s\nwant %s", got, want)
	}
}

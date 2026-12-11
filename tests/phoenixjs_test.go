package tests

import (
	"bufio"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// The stock Phoenix JavaScript client, from tests/phoenixjs (npm ci there first), against the relay.
func TestPhoenixClientJoinsListedChannelsOnly(t *testing.T) {
	srv := start(t)
	endpoint := "ws" + strings.TrimPrefix(srv.URL, "http") + "/socket"
	cmd, next := runNode(t, "phoenixjs/client.mjs", endpoint, issue(t, appA, person{"u1", "s1", []string{"room"}}))

	if s := next(); s.Step != "unlisted" || string(s.Detail) != `"unauthorized"` {
		t.Fatalf("unlisted join: %+v", s)
	}
	if s := next(); s.Step != "ready" {
		t.Fatalf("got %+v", s)
	}
	command(t, srv, appA, "/publish", `{"id":"1","channel":"room","event":"new","payload":{"text":"hello"}}`)
	if s := next(); s.Step != "received" || string(s.Detail) != `{"text":"hello"}` {
		t.Fatalf("got %+v", s)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

// step is one line a Node script printed.
type step struct {
	Step   string          `json:"step"`
	Detail json.RawMessage `json:"detail"`
}

// runNode starts a Node script and returns it with a function that waits for its next step.
func runNode(t *testing.T, script string, args ...string) (*exec.Cmd, func() step) {
	t.Helper()
	cmd := exec.Command("node", append([]string{script}, args...)...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	steps := make(chan step)
	go func() {
		lines := bufio.NewScanner(stdout)
		for lines.Scan() {
			var s step
			if json.Unmarshal(lines.Bytes(), &s) == nil {
				steps <- s
			}
		}
		close(steps)
	}()
	next := func() step {
		t.Helper()
		select {
		case s, ok := <-steps:
			if !ok {
				t.Fatal("the client exited early")
			}
			return s
		case <-time.After(10 * time.Second):
			t.Fatal("the client stalled")
		}
		return step{}
	}
	return cmd, next
}

package jobs

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/staysup/agentbus/queue"
)

// Every reply of the runner protocol carries control's mark: its answers, its
// refusals and its own failures (a 5xx a runner gives up on after a few),
// so a runner tells them from a proxy's 5xx while control restarts, which it
// waits out (runner/await.go). (Fable 2026-12-23: the body's shape was a
// guess.)
func TestEveryRunnerReplyIsMarkedAsControls(t *testing.T) {
	srv, q := newServerQ(t)
	a := enroll(t, srv, 1)
	ask := func(path string, body any) (int, string) {
		t.Helper()
		b, _ := json.Marshal(body)
		req, _ := http.NewRequest("POST", srv.URL+path, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+a.Token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode, resp.Header.Get(ReplyHeader)
	}
	beat := RunnerBeat{Protocol: ProtocolVersion}
	for _, c := range []struct {
		what, path string
		body       any
		status     int
	}{
		{"an answer", "/api/v0/runner/heartbeat", beat, http.StatusOK},
		{"a refusal", "/api/v0/runner/heartbeat", map[string]any{"protocol": ProtocolVersion, "nosuch": 1}, http.StatusBadRequest},
		{"no such path", "/api/v0/runner/nosuch", beat, http.StatusNotFound},
	} {
		if status, mark := ask(c.path, c.body); status != c.status || mark != ReplyControl {
			t.Errorf("%s: %d with %s %q, want %d marked %q", c.what, status, ReplyHeader, mark, c.status, ReplyControl)
		}
	}
	// Control's own failure: its queue cannot be read.
	q.Close()
	if status, mark := ask("/api/v0/runner/take", TakeRequest{Protocol: ProtocolVersion, Lane: queue.LaneInteractive}); status < 500 || mark != ReplyControl {
		t.Errorf("control's own failure: %d with %s %q, want a 5xx marked %q", status, ReplyHeader, mark, ReplyControl)
	}
}

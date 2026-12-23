//go:build integration

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"testing"

	"github.com/staysup/agentbus/testwait"
)

// waitAnswerX is one read of a turn with wait=25: the state it answered, or
// why it did not.
type waitAnswerX struct {
	state string
	err   error
}

// waitTurnX sends GET /api/v0/turns/{id}?wait=25 on a goroutine of its own.
// sent closes once the whole request is on its way to control.
func waitTurnX(x *xproc, turn string) (sent <-chan struct{}, got <-chan waitAnswerX) {
	wrote, out := make(chan struct{}), make(chan waitAnswerX, 1)
	req, _ := http.NewRequest("GET", x.base+"/api/v0/turns/"+turn+"?wait=25", nil)
	req.Header.Set("Authorization", "Bearer "+x.tok)
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) { close(wrote) }}))
	go func() {
		// A connection of its own: one used before could be sent again.
		resp, err := (&http.Transport{}).RoundTrip(req)
		if err != nil {
			out <- waitAnswerX{err: err}
			return
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		var v struct {
			Turn struct {
				State string `json:"state"`
			} `json:"turn"`
		}
		if err == nil {
			err = json.Unmarshal(b, &v)
		}
		out <- waitAnswerX{v.Turn.State, err}
	}()
	return wrote, out
}

// A read with wait hears of a turn's end on a runner in a process of its own,
// and control's stop ends a wait at once with the turn as it stands.
func TestXProcTurnWait(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	release := filepath.Join(t.TempDir(), "release")
	ran := filepath.Join(t.TempDir(), "ran")
	x := startServerEnv(t, nil, "claude")
	x.setAgentEnv("ABTEST_FAKE_MARK="+ran, "ABTEST_FAKE_WAIT="+release, "ABTEST_FAKE_STDOUT=done")
	x.addRunner("far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
		"prompt": "hello", "isolate": true})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("start: %d %+v", code, st)
	}

	// Its agent runs first: until then the turn's start needs control, and a
	// stop in the middle of it fails the turn or holds it up.
	waitFor(t, "the agent to run", func() bool { _, err := os.Stat(ran); return err == nil })
	// Control stops: the wait is answered, never cut off, and control starts
	// again on the same turn, which its runner kept.
	sent, got := waitTurnX(x, st.Turn)
	testwait.Recv(t, "the wait to be sent", sent)
	x.whileStopped(func() {
		if a := testwait.Recv(t, "the wait to end with control", got); a.err != nil || a.state != "working" {
			t.Errorf("control stopped: the wait answered %q, %v; want the turn as it stood", a.state, a.err)
		}
	})

	// As an assistant does: a loop with no sleeps. The agent ends only once
	// the first of its waits is on its way.
	for first := true; ; first = false {
		sent, got := waitTurnX(x, st.Turn)
		if first {
			testwait.Recv(t, "the wait to be sent", sent)
			if err := os.WriteFile(release, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		a := testwait.Recv(t, "a wait to answer", got)
		if a.err != nil {
			t.Fatal(a.err)
		}
		if a.state != "submitted" && a.state != "working" {
			if a.state != "completed" {
				_, why := x.turnOf(st.Turn)
				t.Fatalf("the turn ended %s (%s), want completed", a.state, why)
			}
			break
		}
	}
}

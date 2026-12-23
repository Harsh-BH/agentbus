//go:build integration

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/store"
)

// A runner reads a session's history from control (runner protocol 15),
// across processes: control (agentbus server) and a runner (agentbus runner)
// are separate processes. Once control confirms a finished turn, the runner
// removes it from its own store, and the session's next turn still continues
// with the whole history, read from control's record.

// readCounter is a proxy in front of control that counts the runner's reads
// of its sessions' history (POST .../attempts/{id}/read), and their bytes.
type readCounter struct {
	mu           sync.Mutex
	reads, bytes int
	srv          *httptest.Server
}

func newReadCounter(t *testing.T, control string) *readCounter {
	c := &readCounter{}
	u := mustURL(control)
	p := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(u) }, FlushInterval: -1}
	p.ModifyResponse = func(resp *http.Response) error {
		if !strings.HasSuffix(resp.Request.URL.Path, "/read") {
			return nil
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		c.mu.Lock()
		c.reads++
		c.bytes += len(b)
		c.mu.Unlock()
		resp.Body = io.NopCloser(strings.NewReader(string(b)))
		return nil
	}
	c.srv = httptest.NewServer(p)
	t.Cleanup(c.srv.Close)
	return c
}

// take answers the reads and bytes counted since the last take.
func (c *readCounter) take() (reads, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	reads, bytes = c.reads, c.bytes
	c.reads, c.bytes = 0, 0
	return reads, bytes
}

// runTurnIn runs prompt as the next turn of session, to its end.
func (x *xproc) runTurnIn(session, prompt string) string {
	t := x.t
	t.Helper()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "prompt": prompt, "session": session})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("turn %q: %d %+v", prompt, code, st)
	}
	waitFor(t, "turn "+prompt+" ended", func() bool {
		code, b := x.get("/api/v0/turns/" + st.Turn)
		var tr struct {
			Turn struct {
				State string `json:"state"`
			} `json:"turn"`
		}
		return code == 200 && json.Unmarshal(b, &tr) == nil && tr.Turn.State != "" && tr.Turn.State != "submitted" && tr.Turn.State != "working"
	})
	if _, b := x.get("/api/v0/turns/" + st.Turn); !strings.Contains(string(b), `"state":"completed"`) {
		t.Fatalf("turn %q did not finish: %s", prompt, b)
	}
	return st.Turn
}

// runnerTurns are the turns the runner's own store holds events of, read
// beside the runner, which holds the store open.
func (x *xproc) runnerTurns(name string) []store.TurnRef {
	x.t.Helper()
	st, err := store.OpenReadOnly(filepath.Join(stateOf(x.runnerHomes[name]), "events.db"))
	if err != nil {
		x.t.Fatal(err)
	}
	defer st.Close()
	turns, err := st.RecordedTurns()
	if err != nil {
		x.t.Fatal(err)
	}
	return turns
}

func TestXProcNextTurnReadsHistoryFromControl(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	v := newXVendor(t)
	x := startServerUpstream(t, v.srv.URL, "claude")
	bodies, _ := json.Marshal(map[string][]string{"*": {xFresh()}})
	x.setAgentEnv("ABTEST_FAKE_BODIES=" + string(bodies))
	x.addRunner("far", folder)
	fs := x.folders()
	session := x.runTurns(fs[0].Ref, fs[0].Machine, "remember the word kiwi")

	// Control confirmed the turn, so the runner's own store holds nothing
	// of it: control's record is the turn's one copy.
	waitFor(t, "the runner's store holds no turn", func() bool { return len(x.runnerTurns("far")) == 0 })

	x.runTurnIn(session, "which word?")
	// The next turn's request carries the first turn's history: own replay
	// read it from control, since the runner holds none of it.
	got := v.with("which word?")
	if len(got) == 0 {
		t.Fatal("the next turn reached no vendor")
	}
	if !strings.Contains(got[0], "remember the word kiwi") {
		t.Fatalf("the next turn's request does not carry the first turn's history:\n%s", got[0])
	}
	if !hasKind(x.recordKinds(session), "run.ended") {
		t.Fatal("control's record lacks the turns' ends")
	}
}

// The cost of reading a session's history from control, measured at the
// session's 21st turn: the runner's reads, and the bytes of their answers.
func TestXProcHistoryReadCostAtTurn21(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	v := newXVendor(t)
	x := startServerUpstream(t, v.srv.URL, "claude")
	bodies, _ := json.Marshal(map[string][]string{"*": {xFresh()}})
	x.setAgentEnv("ABTEST_FAKE_BODIES=" + string(bodies))
	c := newReadCounter(t, x.base)
	x.addRunnerVia(c.srv.URL, "far", folder)
	fs := x.folders()
	session := x.runTurns(fs[0].Ref, fs[0].Machine, "turn 1")
	for i := 2; i <= 21; i++ {
		c.take()
		x.runTurnIn(session, fmt.Sprintf("turn %d", i))
		reads, n := c.take()
		if i == 2 || i == 21 {
			t.Logf("turn %d: %d reads of control's record, %d bytes", i, reads, n)
		}
		if reads == 0 {
			t.Fatalf("turn %d read none of its history from control", i)
		}
	}
	if got := v.with("turn 21"); len(got) == 0 || !strings.Contains(got[0], "turn 20") || !strings.Contains(got[0], "turn 1\"") {
		t.Fatal("turn 21's request does not carry the session's whole history")
	}
}

// recordRefuser is a proxy in front of control that answers 500 to every
// record batch of a runner's that holds a run.ended while it is on, as a
// control that cannot store it would: the runner's outbox gives the batch up
// after three tries (runner.recordTries), its finish goes, and control
// closes the turn's run unsettled (jobs.closeOpenRuns). Control then holds
// the turn only in part.
type recordRefuser struct {
	on  atomic.Bool
	srv *httptest.Server
}

func newRecordRefuser(t *testing.T, control string) *recordRefuser {
	c := &recordRefuser{}
	u := mustURL(control)
	p := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(u) }, FlushInterval: -1}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.on.Load() && r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/record") {
			b, _ := io.ReadAll(r.Body)
			if strings.Contains(string(b), `"run.ended"`) {
				// As control answers (jobs.fail, jobs.ReplyHeader): a 500
				// with control's mark is control's failure, which the runner
				// gives up on; any other 5xx is a proxy's, waited out
				// (runner/await.go).
				w.Header().Set(jobs.ReplyHeader, jobs.ReplyControl)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `{"error":"the record could not be stored"}`)
				return
			}
			r.Body = io.NopCloser(strings.NewReader(string(b)))
		}
		p.ServeHTTP(w, r)
	}))
	t.Cleanup(c.srv.Close)
	return c
}

// A turn never runs on a shorter history without saying so (0.7.0 base work
// item 4). Control and the runner are separate processes; control's record
// lacks the end of turn 3, which the runner's outbox gave up. Turn 4 reads
// its history from control, which cannot rebuild turn 3's: turn 4 gets the
// earlier turns as text, and both its own context and control's record
// (history.missing) name turn 3 as the history it lacks.
func TestXProcGapInControlsRecordIsSaid(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	v := newXVendor(t)
	x := startServerUpstream(t, v.srv.URL, "claude")
	bodies, _ := json.Marshal(map[string][]string{"*": {xFresh()}})
	x.setAgentEnv("ABTEST_FAKE_BODIES=" + string(bodies))
	c := newRecordRefuser(t, x.base)
	x.addRunnerVia(c.srv.URL, "far", folder)
	fs := x.folders()
	session := x.runTurns(fs[0].Ref, fs[0].Machine, "remember the word kiwi", "and the word plum")

	c.on.Store(true)
	code, st := x.startTurnX(map[string]any{"agent": "claude", "prompt": "the third turn", "session": session})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("turn 3: %d %+v", code, st)
	}
	gap := st.Turn
	waitFor(t, "control closed turn 3 without its end", func() bool {
		_, b := x.get("/api/v0/sessions/" + session + "/events")
		return strings.Contains(string(b), `"unsettled":true`)
	})
	c.on.Store(false)

	code, st = x.startTurnX(map[string]any{"agent": "claude", "prompt": "which words?", "session": session})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("turn 4: %d %+v", code, st)
	}
	waitFor(t, "turn 4 reached the vendor", func() bool { return len(v.with("which words?")) > 0 })
	got := v.with("which words?")[0]
	if !strings.Contains(got, "The history missing is turn "+gap+"'s") {
		t.Fatalf("turn 4's context does not name turn 3 as missing:\n%s", got)
	}
	if !strings.Contains(got, "remember the word kiwi") {
		t.Fatalf("turn 4 lost the earlier turns' text too:\n%s", got)
	}
	waitFor(t, "control's record says turn 4 lacks turn 3's history", func() bool {
		_, b := x.get("/api/v0/sessions/" + session + "/events")
		var evs struct {
			Events []struct {
				Kind    string   `json:"kind"`
				Turn    string   `json:"turn"`
				Missing []string `json:"missing"`
			} `json:"events"`
		}
		if json.Unmarshal(b, &evs) != nil {
			return false
		}
		for _, e := range evs.Events {
			if e.Kind == "history.missing" && e.Turn == st.Turn && len(e.Missing) == 1 && e.Missing[0] == gap {
				return true
			}
		}
		return false
	})
}

//go:build integration

package main

// A restart of control loses no turn and delays none, across processes:
// control and a runner of their own, control stopped at the exact point by a
// file the runner waits on or a line it logs. (Seen 2026-12-23 by a builder:
// a turn whose setup met a stopped control ended failed, and a turn queued
// as control came back started about a minute after control had stopped.)

import (
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/runner"
)

// runnerLogOf is the runner name's own log.
func (x *xproc) runnerLogOf(name string) string {
	b, _ := os.ReadFile(filepath.Join(stateOf(x.runnerHomes[name]), "logs", "service.log"))
	return string(b)
}

// attemptsOf counts the attempts control made of turn's job, read from its
// queue read-only.
func (x *xproc) attemptsOf(turn string) int {
	t := x.t
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(x.serverHome, "jobs.db")+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM attempts a JOIN jobs j ON a.job = j.id WHERE j.turn = ?`, turn).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Control stops after the runner started the turn on it and before the turn
// reads its session from control's record: the read waits for control, and
// the turn runs once control is back, in the attempt it had. (Before 0.7.2 the
// read failed at once and the turn ended failed: "control's record of this
// session could not be read".)
func TestXProcControlStopsWhileATurnIsSetUp(t *testing.T) {
	t.Parallel() // its own control, runner and data folders
	folder := t.TempDir()
	hold := filepath.Join(t.TempDir(), "setup")
	x := startServer(t, "claude")
	x.setAgentEnv("AGENTBUS_TEST_SETUP_HOLD="+hold, "ABTEST_FAKE_STDOUT=done")
	x.addRunner("far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
		"prompt": "hello", "isolate": true})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("start: %d %+v", code, st)
	}
	waitFor(t, "the runner holds the started turn before its setup", func() bool {
		return strings.Contains(x.runnerLogOf("far"), "test.setup_hold job=")
	})
	x.whileStopped(func() {
		// The setup goes on with control away, and reaches its first read
		// of control's record.
		if err := os.WriteFile(hold, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the turn's setup reads control's record while control is away", func() bool {
			return strings.Contains(x.runnerLogOf("far"), "history.read_waits")
		})
	})
	if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
		t.Fatalf("the turn ended %s (%s), want finished", state, why)
	}
	// It ran once, in the attempt control started before it stopped.
	if n := x.attemptsOf(st.Turn); n != 1 {
		t.Fatalf("the turn's job has %d attempts, want 1", n)
	}
}

// reRetry is a runner's line for a take control did not answer.
var reRetry = regexp.MustCompile(`not reachable; retrying in (\d+)s`)

// longestRetry is the longest wait between takes the log names.
func longestRetry(log string) time.Duration {
	var most time.Duration
	for _, m := range reRetry.FindAllStringSubmatch(log, -1) {
		n, _ := strconv.Atoi(m[1])
		most = max(most, time.Duration(n)*time.Second)
	}
	return most
}

// Control stops while the runner's takes wait on it for a job (a take is a
// long poll, under way whenever the runner has no job), and stays away until
// the runner's wait between takes is at its longest: that wait is never more
// than a turn's end waits (runner.FinishRetry), so a turn queued as control
// is back starts within it. (Before 0.7.2 the wait grew to 30 s: control away
// 33 s, the turn started 28 s after control was back.)
func TestXProcControlStopsWhileARunnerTakes(t *testing.T) {
	t.Parallel() // its own control, runner and data folders
	folder := t.TempDir()
	x := startServer(t, "claude")
	x.setAgentEnv("ABTEST_FAKE_STDOUT=done")
	x.addRunner("far", folder)
	fs := x.folders()
	turn := func() {
		t.Helper()
		code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
			"prompt": "hello", "isolate": true})
		if code/100 != 2 || st.Turn == "" {
			t.Fatalf("start: %d %+v", code, st)
		}
		if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
			t.Fatalf("the turn ended %s (%s), want finished", state, why)
		}
	}
	// A turn first: the runner's report is on control, so what follows
	// waits on the takes alone.
	turn()
	x.whileStopped(func() {
		waitFor(t, "the runner's wait between takes reaches its bound", func() bool {
			return longestRetry(x.runnerLogOf("far")) >= runner.FinishRetry
		})
	})
	if w := longestRetry(x.runnerLogOf("far")); w > runner.FinishRetry {
		t.Fatalf("the runner waited %s between takes while control was away, want at most %s", w, runner.FinishRetry)
	}
	turn()
}

// readHole is a proxy in front of control that answers every history read
// with a 502 of its own while it is on, as a proxy does while control
// restarts, and hands everything else to control.
func readHole(t *testing.T, control string) (*httptest.Server, *atomic.Bool) {
	t.Helper()
	var on atomic.Bool
	on.Store(true)
	u := mustURL(control)
	p := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(u) }, FlushInterval: -1}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if on.Load() && r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/read") {
			http.Error(w, "Bad Gateway", http.StatusBadGateway)
			return
		}
		p.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, &on
}

// A person's stop ends a turn whose setup waits for control at once, as
// stopped: the read's wait ends on the stop, and the turn ends cancelled.
// The runner reaches control through a proxy that answers its reads with a
// 502, which the read waits out. (Fable, 2026-12-23 P2: the wait did not
// watch the stop, and a proxy's 502 ended the read after three, failing the
// turn.)
func TestXProcStopEndsATurnWaitingForControl(t *testing.T) {
	t.Parallel() // its own control, runner and data folders
	folder := t.TempDir()
	x := startServer(t, "claude")
	x.setAgentEnv("ABTEST_FAKE_STDOUT=done")
	p, _ := readHole(t, x.base)
	x.addRunnerVia(p.URL, "far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
		"prompt": "hello", "isolate": true})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("start: %d %+v", code, st)
	}
	waitFor(t, "the turn's setup waits for control's record", func() bool {
		return strings.Contains(x.runnerLogOf("far"), "history.read_waits")
	})
	if code, b := x.post("/api/v0/turns/"+st.Turn+"/stop", nil); code != 202 {
		t.Fatalf("stop the turn: %d %s", code, b)
	}
	if state, why := waitEndedState(t, x, st.Turn); state != "canceled" {
		t.Fatalf("the turn ended %s (%s), want canceled", state, why)
	}
}

// A runner that stops while its turn's setup waits for control ends the turn
// as a stop elsewhere in setup does: failed, runner_stopped (setupStopped),
// not as a setup refusal that asks to check the runner reaches control.
func TestXProcRunnerStoppedWhileASetupWaitsForControl(t *testing.T) {
	t.Parallel() // its own control, runner and data folders
	folder := t.TempDir()
	x := startServer(t, "claude")
	x.setAgentEnv("ABTEST_FAKE_STDOUT=done")
	p, _ := readHole(t, x.base)
	rn := x.startRunner(p.URL, "far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
		"prompt": "hello", "isolate": true})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("start: %d %+v", code, st)
	}
	waitFor(t, "the turn's setup waits for control's record", func() bool {
		return strings.Contains(x.runnerLogOf("far"), "history.read_waits")
	})
	_ = rn.Process.Signal(syscall.SIGTERM)
	if state, why := waitEndedState(t, x, st.Turn); state != "failed" || why != "the turn was stopped before it started" {
		t.Fatalf("the turn ended %s (%s), want failed as stopped before it started", state, why)
	}
	if reason := x.jobReasonOf(st.Turn); reason != runner.ReasonRunnerStopped {
		t.Fatalf("the turn's job ended %q, want %q", reason, runner.ReasonRunnerStopped)
	}
}

// jobReasonOf is the reason control's queue holds for turn's job, read
// read-only.
func (x *xproc) jobReasonOf(turn string) string {
	t := x.t
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(x.serverHome, "jobs.db")+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var reason sql.NullString
	if err := db.QueryRow(`SELECT reason FROM jobs WHERE turn = ?`, turn).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	return reason.String
}

// endRefuser is a proxy in front of control for a turn whose end the runner
// still holds when the session's next turn is set up. While it refuses,
// every record batch that holds a run.ended is answered in control's own
// words with a 500 until control took a finish (the runner gives the batch
// up after three, and its finish goes: jobs.closeOpenRuns), and with a 502 of
// the proxy's own from then on, as while control restarts, so the runner's
// outbox keeps the batch (runner/await.go).
type endRefuser struct {
	srv      *httptest.Server
	refusing atomic.Bool
	finished atomic.Bool
}

func newEndRefuser(t *testing.T, control string) *endRefuser {
	t.Helper()
	c := &endRefuser{}
	c.refusing.Store(true)
	u := mustURL(control)
	p := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(u) }, FlushInterval: -1,
		ModifyResponse: func(resp *http.Response) error {
			if strings.HasSuffix(resp.Request.URL.Path, "/finish") && resp.StatusCode == http.StatusOK {
				c.finished.Store(true)
			}
			return nil
		}}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.refusing.Load() && r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/record") {
			b, _ := io.ReadAll(r.Body)
			if strings.Contains(string(b), `"run.ended"`) {
				if c.finished.Load() {
					http.Error(w, "Bad Gateway", http.StatusBadGateway)
					return
				}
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

// outboxOf counts the attempts in the runner name's outbox.
func (x *xproc) outboxOf(name string) int {
	es, _ := os.ReadDir(filepath.Join(stateOf(x.runnerHomes[name]), outboxDir))
	n := 0
	for _, e := range es {
		if strings.HasSuffix(e.Name(), ".json") {
			n++
		}
	}
	return n
}

// The session's next turn is set up while control is stopped, and the
// runner still holds the end of the session's earlier turn: its setup sends
// that end once control is back, through the 502s of the proxy in front of
// control while control is away, and the turn runs. (Before 0.7.2 the turn
// ended failed: FlushFailed.)
func TestXProcControlStopsWhileASessionsNextTurnIsSetUp(t *testing.T) {
	t.Parallel() // its own control, runner and data folders
	folder := t.TempDir()
	hold := filepath.Join(t.TempDir(), "setup")
	if err := os.WriteFile(hold, nil, 0o600); err != nil {
		t.Fatal(err) // the first turn's setup is not held
	}
	x := startServer(t, "claude")
	x.setAgentEnv("AGENTBUS_TEST_SETUP_HOLD="+hold, "ABTEST_FAKE_STDOUT=done")
	p := newEndRefuser(t, x.base)
	x.addRunnerVia(p.srv.URL, "far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
		"prompt": "hello", "isolate": true})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("start: %d %+v", code, st)
	}
	if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
		t.Fatalf("the first turn ended %s (%s), want finished", state, why)
	}
	if n := x.outboxOf("far"); n != 1 {
		t.Fatalf("%d attempts in the runner's outbox after the first turn, want its own", n)
	}
	// The next turn's setup is held, and control stopped in it.
	if err := os.Remove(hold); err != nil {
		t.Fatal(err)
	}
	code, st2 := x.startTurnX(map[string]any{"session": st.Session, "agent": "claude", "prompt": "again"})
	if code/100 != 2 || st2.Turn == "" {
		t.Fatalf("second turn: %d %+v", code, st2)
	}
	waitFor(t, "the runner holds the second turn before its setup", func() bool {
		return strings.Count(x.runnerLogOf("far"), "test.setup_hold job=") == 2
	})
	x.whileStopped(func() {
		p.refusing.Store(false)
		if err := os.WriteFile(hold, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the setup's send of the earlier turn waits for control", func() bool {
			return strings.Contains(x.runnerLogOf("far"), "outbox.flush_waits")
		})
	})
	if state, why := waitEndedState(t, x, st2.Turn); state != "completed" {
		t.Fatalf("the second turn ended %s (%s), want finished", state, why)
	}
	waitFor(t, "the earlier turn's end leaves the outbox", func() bool { return x.outboxOf("far") == 0 })
}

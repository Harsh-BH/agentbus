package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/testwait"
)

// Each test here hands the runner a clock whose every wait is over at once
// (Runner.clock), so a wait for control takes no real time.

func noWait(time.Duration) <-chan time.Time {
	c := make(chan time.Time, 1)
	c <- time.Time{}
	return c
}

// answer is one reply of a scripted control.
type answer func(w http.ResponseWriter)

// proxyDown is a proxy's answer while control restarts: a 502 with a body
// of its own, not control's.
func proxyDown(w http.ResponseWriter) { http.Error(w, "Bad Gateway", http.StatusBadGateway) }

// hangUp is no answer at all: the connection closed, as a control that
// stopped closes it.
func hangUp(w http.ResponseWriter) {
	if c, _, err := http.NewResponseController(w).Hijack(); err == nil {
		c.Close()
	}
}

// cutShort is a reply control began and never finished.
func cutShort(w http.ResponseWriter) {
	c, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"found\":")
	_ = buf.Flush()
	c.Close()
}

func notJSON(w http.ResponseWriter) { w.WriteHeader(http.StatusOK); _, _ = w.Write([]byte("<html>")) }

func controlsOwn500(w http.ResponseWriter) { controlFails(w, http.StatusInternalServerError) }

// proxy500 is a proxy's 500 whose body has control's shape, but not
// control's mark (jobs.ReplyHeader): no answer from control.
func proxy500(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	_ = json.NewEncoder(w).Encode(jobs.JobError{Error: "upstream unavailable"})
}

func found(w http.ResponseWriter) {
	_ = json.NewEncoder(w).Encode(jobs.HistoryAnswer{Found: true, Value: json.RawMessage(`{}`)})
}

// script answers each call with the next of its answers, and the last one
// from then on, counting the calls; each answer is told the call's number.
type script struct {
	mu      sync.Mutex
	calls   int
	answers []answer
	on      func(n int) // after each call, told its number
}

func (s *script) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.calls++
	n := s.calls
	a := s.answers[min(n, len(s.answers))-1]
	s.mu.Unlock()
	a(w)
	if s.on != nil {
		s.on(n)
	}
}

func (s *script) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// readWorld is a runner whose control is c, and the attempt of turn t_2 of
// session s1 running on it, as its setup's reads go through it.
func readWorld(t *testing.T, c http.Handler) (*Runner, *attempt) {
	t.Helper()
	w := newOutboxWorld(t)
	r := w.historyRunner(t, c)
	r.clock = noWait
	at := relayedAttempt(r)
	at.job.Turn, at.job.ID, at.a.ID = "t_2", "job_2", "att_2"
	at.run = context.Background()
	return r, at
}

func readOnce(r *Runner, at *attempt) error {
	_, err := NewHistory(r.cfg.Store).read(at, jobs.HistoryRead{Op: jobs.ReadContinuation, Session: "s1"})
	return err
}

// A reply that will not get better ends the read after recordTries in a
// row, with control's read failing (Fable, 2026-12-23 P2: a cut reply, one
// not read in time or not JSON was asked again every 5 s for ever).
func TestReadEndsOnAReplyThatWillNotGetBetter(t *testing.T) {
	for name, a := range map[string]answer{"cut": cutShort, "not JSON": notJSON, "control's own 500": controlsOwn500} {
		t.Run(name, func(t *testing.T) {
			c := &script{answers: []answer{a}}
			r, at := readWorld(t, c)
			if err := readOnce(r, at); !errors.Is(err, ErrControlRead) {
				t.Fatalf("the read answered %v, want ErrControlRead", err)
			}
			if n := c.count(); n != recordTries {
				t.Fatalf("control was asked %d times, want %d", n, recordTries)
			}
		})
	}
}

// No answer from control is waited out: no connection, and a proxy's 502
// while control restarts, or its 500 in control's words but without
// control's mark (Fable 2026-12-23: the body's shape was a guess). A reply that will not get better between them
// counts afresh each time, since control went away in between (Fable,
// 2026-12-23 P2: a proxy's 502 ended the read after three).
func TestReadWaitsOutAProxyAndAStoppedControl(t *testing.T) {
	c := &script{answers: []answer{proxyDown, proxyDown, hangUp, controlsOwn500, controlsOwn500, proxyDown, hangUp,
		controlsOwn500, controlsOwn500, proxy500, proxy500, proxy500, found}}
	r, at := readWorld(t, c)
	if err := readOnce(r, at); err != nil {
		t.Fatalf("the read failed across control's restart: %v", err)
	}
	if n := c.count(); n != 13 {
		t.Fatalf("control was asked %d times, want 13", n)
	}
}

// What ends the wait, at the call it is in: the person's stop, control
// saying the attempt is not current, the runner stopping. (Fable,
// 2026-12-23 P2: a stop did nothing while the read waited.)
func TestReadStopsWaitingOnAStop(t *testing.T) {
	for _, end := range []string{"cancel", "stale", "runner stops"} {
		t.Run(end, func(t *testing.T) {
			c := &script{answers: []answer{proxyDown}}
			r, at := readWorld(t, c)
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			at.run = ctx
			c.on = func(int) {
				switch end {
				case "cancel":
					at.cancelOnce.Do(func() { close(at.cancel) })
				case "stale":
					at.staleOnce.Do(func() { close(at.stale) })
				default:
					stop()
				}
			}
			if err := readOnce(r, at); !errors.Is(err, ErrControlRead) {
				t.Fatalf("the read answered %v, want ErrControlRead", err)
			}
			if n := c.count(); n != 1 {
				t.Fatalf("control was asked %d times after the %s, want 1", n, end)
			}
		})
	}
}

// A runner that retires takes no new job, but its turn in setup still waits
// for control: a restart of up from a new build retires the runner, and is
// the most common restart (Fable, 2026-12-23 P2: the wait gave up after five
// tries once the runner retired).
func TestRetiringRunnerStillWaitsForItsTurn(t *testing.T) {
	c := &script{answers: []answer{hangUp, hangUp, hangUp, hangUp, hangUp, hangUp, hangUp, hangUp, found}}
	r, at := readWorld(t, c)
	retire := make(chan struct{})
	close(retire)
	r.cfg.Retire = retire
	if err := readOnce(r, at); err != nil {
		t.Fatalf("a retiring runner's read failed: %v", err)
	}
}

// flushWorld is t_1 of session s1 in the outbox with call-1 unsent, as a
// runner stopped mid-turn with control away leaves it, and a runner whose
// control is c, setting up t_2 of the session.
func flushWorld(t *testing.T, c http.Handler) (*outboxWorld, *Runner, *attempt) {
	t.Helper()
	w := newOutboxWorld(t)
	w.stopped(t)
	r := w.historyRunner(t, c)
	r.clock = noWait
	self := relayedAttempt(r)
	self.job.Turn, self.job.ID, self.a.ID = "t_2", "job_2", "att_2"
	return w, r, self
}

// A turn set up while control restarts sends what the runner holds of its
// session's earlier turns once control is back, through a proxy's 502s and
// no answer at all, and starts. (Before 0.7.2 one pass with control away
// failed the turn: FlushFailed; Fable, 2026-12-23 P2: a proxy's 502 still
// did.)
func TestFlushSessionWaitsForControl(t *testing.T) {
	control := &fakeControl{events: map[string]bool{}}
	// Six calls through control's restart, then control.
	c := &script{answers: []answer{proxyDown, proxyDown, proxyDown, proxyDown, hangUp, proxyDown}}
	mux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.count() < len(c.answers) {
			c.ServeHTTP(w, r)
			return
		}
		control.ServeHTTP(w, r)
	})
	w, r, self := flushWorld(t, mux)
	if !r.flushSession(context.Background(), "s1", self) {
		t.Fatal("the flush gave up while control restarted")
	}
	control.mu.Lock()
	got := control.events["call-1"]
	control.mu.Unlock()
	if !got {
		t.Fatal("control did not get the earlier turn's call")
	}
	if n := w.entries(t); n != 0 {
		t.Fatalf("%d attempts still in the outbox", n)
	}
}

// The flush's wait ends as the read's does: on the person's stop, the
// attempt no longer control's, the runner stopping, and after recordTries of
// control's own failures.
func TestFlushSessionStopsWaiting(t *testing.T) {
	for _, end := range []string{"cancel", "stale", "runner stops", "control's own 500"} {
		t.Run(end, func(t *testing.T) {
			c := &script{answers: []answer{proxyDown}}
			if end == "control's own 500" {
				c.answers = []answer{controlsOwn500}
			}
			_, r, self := flushWorld(t, c)
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			c.on = func(int) {
				switch end {
				case "cancel":
					self.cancelOnce.Do(func() { close(self.cancel) })
				case "stale":
					self.staleOnce.Do(func() { close(self.stale) })
				case "runner stops":
					stop()
				}
			}
			if r.flushSession(ctx, "s1", self) {
				t.Fatal("the flush said control took the session")
			}
			want := 1
			if end == "control's own 500" {
				want = recordTries
			}
			if n := c.count(); n != want {
				t.Fatalf("control was asked %d times, want %d", n, want)
			}
		})
	}
}

// entryFives is the count t_1's outbox entry holds of control's 5xx answers
// to its record; setEntryFives sets it, as the drain's earlier passes did.
func entryFives(t *testing.T, w *outboxWorld) int {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(w.outbox, "att_1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var e outboxEntry
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatal(err)
	}
	return e.Fives
}

func setEntryFives(t *testing.T, w *outboxWorld, n int) {
	t.Helper()
	p := filepath.Join(w.outbox, "att_1.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	var e outboxEntry
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatal(err)
	}
	e.Fives = n
	if b, err = json.Marshal(e); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A turn's wait for control never gives up another turn's record. Control
// answers its own 500, or its replies are cut, through a whole flush: the
// flush fails (the turn being set up ends failed, FlushFailed), the earlier
// turn's entry stays in the outbox with the count the drain had left, and
// the drain sends it once control is well. (Review 2026-12-23: the flush's
// three tries took the entry out of the outbox for good.)
func TestFlushNeverGivesUpAnEarlierTurnsRecord(t *testing.T) {
	for name, a := range map[string]answer{"control's own 500": controlsOwn500, "cut": cutShort} {
		t.Run(name, func(t *testing.T) {
			c := &script{answers: []answer{a}}
			w, r, self := flushWorld(t, c)
			setEntryFives(t, w, 1)
			if r.flushSession(context.Background(), "s1", self) {
				t.Fatal("the flush said control took the session")
			}
			if n := c.count(); n != recordTries {
				t.Fatalf("control was asked %d times, want %d", n, recordTries)
			}
			if n := w.entries(t); n != 1 {
				t.Fatalf("%d attempts in the outbox after the flush, want the earlier turn's", n)
			}
			if n := entryFives(t, w); n != 1 {
				t.Fatalf("the earlier turn's count is %d after the flush, want the drain's 1", n)
			}
			control := &fakeControl{events: map[string]bool{}}
			w.runner(t, control, nil).drainOutbox(context.Background())
			control.mu.Lock()
			got := control.events["call-1"]
			control.mu.Unlock()
			if !got || w.entries(t) != 0 {
				t.Fatalf("the drain did not send the earlier turn's record (sent %v, %d entries left)", got, w.entries(t))
			}
		})
	}
}

// Only control's own answer gives a record up: replies cut on the way, pass
// after pass of the drain, keep it, and count nothing.
func TestOutboxKeepsARecordThroughCutReplies(t *testing.T) {
	w := newOutboxWorld(t)
	w.stopped(t)
	for range recordTries + 1 {
		w.runner(t, &script{answers: []answer{cutShort}}, nil).drainOutbox(context.Background())
	}
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox after cut replies, want 1", n)
	}
	if n := entryFives(t, w); n != 0 {
		t.Fatalf("cut replies counted %d towards giving the record up, want 0", n)
	}
}

// A first turn whose start control's record took, and whose child then
// failed to start, with no stop: its refusal still claims the session's
// workspace, so control learns the session has a copy on this runner.
// (Fable 2026-12-23: setupStopped, now also called after a refused start,
// let go of the workspace before it looked for a stop.)
func TestRefusedStartAfterItsRecordStillClaimsTheWorkspace(t *testing.T) {
	_, at := readWorld(t, http.NotFoundHandler())
	at.job.Session = ""
	at.session = "s1" // Request.Recorded named it
	ws := &queue.Workspace{Session: "s1", Kind: queue.WorkspaceCopy, Space: "s1"}
	at.ws = ws
	if at.r.setupStopped(context.Background(), at) {
		t.Fatal("setupStopped saw a stop where none came")
	}
	var f queue.Finish
	at.claim(&f)
	if f.Workspace != ws || f.Session != "s1" {
		t.Fatalf("the refused start's finish claims %+v of session %q, want the copy it made", f.Workspace, f.Session)
	}
}

// An outbox entry has one owner at a time: while a turn's flush sends an
// earlier turn's record, the drain leaves that entry to it, so neither drops
// the entry while the other writes it back. (Fable 2026-12-23: the flush and
// the drain each worked the entry with a cursor and a count of their own.)
func TestTheDrainLeavesAnEntryAFlushWorks(t *testing.T) {
	control := &fakeControl{events: map[string]bool{}}
	var calls atomic.Int32
	inFlight, release := make(chan struct{}), make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(inFlight)
			<-release
		}
		control.ServeHTTP(w, r)
	})
	w, r, self := flushWorld(t, h)
	flushed := make(chan bool, 1)
	go func() { flushed <- r.flushSession(context.Background(), "s1", self) }()
	testwait.Recv(t, "the flush to send the earlier turn's record", inFlight)
	r.drainOutbox(context.Background())
	if n := calls.Load(); n != 1 {
		t.Fatalf("control got %d sends of the entry while the flush worked it, want only the flush's", n)
	}
	close(release)
	if !testwait.Recv(t, "the flush to end", flushed) {
		t.Fatal("the flush said control did not take the session")
	}
	if n := w.entries(t); n != 0 {
		t.Fatalf("%d attempts in the outbox after the flush, want 0", n)
	}
}

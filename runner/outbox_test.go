package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// outboxWorld is a runner's store, outbox and finishes on disk, which a
// runner and the one after it share, as the runners of one machine do.
type outboxWorld struct {
	st               *store.Store
	outbox, finishes string
	now              time.Time
}

func newOutboxWorld(t *testing.T) *outboxWorld {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return &outboxWorld{st: st, outbox: t.TempDir(), finishes: t.TempDir(), now: time.Now().UTC()}
}

// record writes the turn's events to the runner's own store.
func (w *outboxWorld) record(t *testing.T, ids ...string) {
	t.Helper()
	for _, id := range ids {
		e := event.Event{ID: id, Kind: event.ModelResponded, Exchange: "x-" + id, Time: w.now, Session: "s1", Turn: "t_1"}
		if _, _, err := w.st.Append(e); err != nil {
			t.Fatal(err)
		}
	}
}

func (w *outboxWorld) runner(t *testing.T, control http.Handler, settled func(string, string) bool) *Runner {
	t.Helper()
	srv := httptest.NewServer(control)
	t.Cleanup(srv.Close)
	return &Runner{cfg: Config{Queue: srv.URL, Store: w.st, Forward: true, NoSecrets: true, Finishes: w.finishes, Outbox: w.outbox,
		Settled: settled, Logf: t.Logf, HTTP: srv.Client()}, token: "tok", heartbeat: time.Hour, attempts: map[string]*attempt{}}
}

// ownAttempt is the own-login turn t_1's attempt on r, as work starts it.
func ownAttempt(r *Runner) *attempt {
	at := &attempt{r: r, session: "s1", cancel: make(chan struct{}), stale: make(chan struct{})}
	at.job = queue.Job{ID: "job_1", Kind: queue.KindTurn, Turn: "t_1", Session: "s1"}
	at.a.ID, at.a.Number, at.a.OwnLogin = "att_1", 1, true
	return at
}

func (w *outboxWorld) entries(t *testing.T) int {
	t.Helper()
	d, _ := os.ReadDir(w.outbox)
	return len(d)
}

// A runner stopped mid-turn, before its finish was saved, with control away:
// the calls its gateway recorded are in its store only. The next runner of
// the machine sends them when it starts, and the attempt leaves the outbox
// (review t_ad2720335c4db144 P1: only a saved finish was sent again, so
// these calls never reached control).
func TestOutboxSendsARunnersCallsAfterItStoppedMidTurn(t *testing.T) {
	w := newOutboxWorld(t)
	first := w.runner(t, http.NotFoundHandler(), nil)
	at := ownAttempt(first)
	first.registerAttempt(at)
	first.openOutbox(at)
	w.record(t, "call-1", "call-2")
	// Control is away: the live forward is not taken, and the runner is
	// gone with no end kept.
	at.forward(context.Background(), "s1", false)

	control := &fakeControl{events: map[string]bool{}}
	second := w.runner(t, control, nil)
	second.drainOutbox(context.Background())
	control.mu.Lock()
	got := len(control.events)
	control.mu.Unlock()
	if got != 2 {
		t.Fatalf("control got %d of the stopped runner's 2 calls", got)
	}
	if n := w.entries(t); n != 0 {
		t.Fatalf("%d attempts still in the outbox", n)
	}
}

// A call that outlasts the settle's time limit still reaches control: the
// limit only marks the turn unsettled, and the attempt stays in the outbox
// until the call is recorded and sent (review t_ad2720335c4db144 P1: its
// events arrived after the last forward, and control missed the call).
func TestOutboxSendsACallThatOutlastedTheSettle(t *testing.T) {
	w := newOutboxWorld(t)
	var settled atomic.Bool
	control := &fakeControl{events: map[string]bool{}}
	r := w.runner(t, control, func(string, string) bool { return settled.Load() })
	at := ownAttempt(r)
	r.registerAttempt(at)
	r.openOutbox(at)
	w.record(t, "call-1")
	// The turn's end: its record goes, control has it, the work is done.
	if took, _ := at.forward(context.Background(), "s1", true); !took {
		t.Fatal("the turn's record was not taken")
	}
	r.endOutbox(context.Background(), at)
	r.unregisterAttempt(at)
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox while a call is still open, want 1", n)
	}
	// The call that outlasted the settle is recorded now.
	w.record(t, "late-call")
	settled.Store(true)
	r.drainOutbox(context.Background())
	control.mu.Lock()
	late := control.events["late-call"]
	control.mu.Unlock()
	if !late {
		t.Fatal("the call that outlasted the settle never reached control")
	}
	if n := w.entries(t); n != 0 {
		t.Fatalf("%d attempts still in the outbox", n)
	}
}

// The cursor moves only when control took a batch: what control took is not
// sent again by the next runner, and what it did not take is.
func TestOutboxCursorMovesOnlyOnWhatControlTook(t *testing.T) {
	w := newOutboxWorld(t)
	control := &fakeControl{events: map[string]bool{}}
	first := w.runner(t, control, nil)
	at := ownAttempt(first)
	first.registerAttempt(at)
	first.openOutbox(at)
	w.record(t, "taken")
	at.forward(context.Background(), "s1", false)

	w.record(t, "not-taken")
	next := &fakeControl{events: map[string]bool{}}
	second := w.runner(t, next, nil)
	second.drainOutbox(context.Background())
	next.mu.Lock()
	defer next.mu.Unlock()
	if next.events["taken"] || !next.events["not-taken"] || len(next.events) != 1 {
		t.Fatalf("the next runner sent %v, want only what control had not taken", next.events)
	}
}

// An attempt this runner works on sends its own record, and one whose end is
// kept sends it with the end (pending.go): the drain leaves both alone.
func TestOutboxLeavesLiveAndKeptAttempts(t *testing.T) {
	w := newOutboxWorld(t)
	control := &fakeControl{events: map[string]bool{}}
	r := w.runner(t, control, nil)
	at := ownAttempt(r)
	r.registerAttempt(at)
	r.openOutbox(at)
	w.record(t, "call-1")
	r.drainOutbox(context.Background())
	if len(control.events) != 0 || w.entries(t) != 1 {
		t.Fatalf("the drain sent a live attempt's record: %v", control.events)
	}
	r.unregisterAttempt(at)
	r.keep(at, queue.Finish{Status: queue.Finished, Session: "s1", Result: []byte(`{"state":"finished"}`)})
	r.drainOutbox(context.Background())
	if len(control.events) != 0 || w.entries(t) != 1 {
		t.Fatalf("the drain sent a kept attempt's record: %v", control.events)
	}
}

// Only control's answer lets an attempt leave the outbox: a refused batch is
// one, the runner's own store failing to read is not (CodeRabbit,
// 2026-12-03: a local read error dropped the entry as a refusal).
func TestOutboxLeavesOnlyOnControlsAnswer(t *testing.T) {
	w := newOutboxWorld(t)
	first := w.runner(t, http.NotFoundHandler(), nil)
	at := ownAttempt(first)
	first.registerAttempt(at)
	first.openOutbox(at)
	w.record(t, "call-1")

	// The next runner's store cannot be read.
	broken, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	broken.Close()
	control := &fakeControl{events: map[string]bool{}}
	second := w.runner(t, control, nil)
	second.cfg.Store = broken
	second.drainOutbox(context.Background())
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox after the store failed to read, want 1", n)
	}

	// Control refuses the batch: its answer, so the attempt leaves.
	refusing := w.runner(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadRequest) }), nil)
	refusing.drainOutbox(context.Background())
	if n := w.entries(t); n != 0 {
		t.Fatalf("%d attempts in the outbox after control refused the record, want 0", n)
	}
}

// A turn whose place in the outbox cannot be kept on disk does not start
// (CodeRabbit, 2026-12-03: it ran with no entry, so a runner stopped then
// left its record to nobody).
func TestOutboxOpenFailsWithoutDisk(t *testing.T) {
	w := newOutboxWorld(t)
	r := w.runner(t, http.NotFoundHandler(), nil)
	// A file where the outbox's folder must be.
	r.cfg.Outbox = filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(r.cfg.Outbox, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if r.openOutbox(ownAttempt(r)) != NoOutbox {
		t.Fatal("the outbox said it holds the turn with no place on disk")
	}
}

// awayRunner is a runner of w whose control does not answer at all.
func (w *outboxWorld) awayRunner(t *testing.T) *Runner {
	t.Helper()
	r := w.runner(t, http.NotFoundHandler(), nil)
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	r.cfg.Queue = srv.URL
	return r
}

// stopped leaves t_1's attempt in the outbox with call-1 unsent, as a
// runner stopped mid-turn with control away does.
func (w *outboxWorld) stopped(t *testing.T) {
	t.Helper()
	first := w.awayRunner(t)
	at := ownAttempt(first)
	first.registerAttempt(at)
	if why := first.openOutbox(at); why != "" {
		t.Fatal(why)
	}
	w.record(t, "call-1")
}

// A batch control answers with a 5xx is tried again on later passes, and
// given up after recordTries of them in a row, counted on disk, so a runner
// that starts next goes on from the count (Codex t_fe74a2e9e4eb62cb: the
// outbox retried a 5xx every pass for ever).
func TestOutboxGivesUpAfterRepeated5xx(t *testing.T) {
	w := newOutboxWorld(t)
	w.stopped(t)
	// Control's own failure: a 500 with its error body (await.go).
	failing := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { controlFails(w, http.StatusInternalServerError) })
	for pass := 1; pass <= recordTries; pass++ {
		// A runner of its own each pass: the count is the entry's, on disk.
		w.runner(t, failing, nil).drainOutbox(context.Background())
		want := 1
		if pass == recordTries {
			want = 0
		}
		if n := w.entries(t); n != want {
			t.Fatalf("after %d passes with a 5xx: %d attempts in the outbox, want %d", pass, n, want)
		}
	}
}

// Control away is not a 5xx: no count, the attempt stays.
func TestOutboxKeepsAnAttemptWhileControlIsAway(t *testing.T) {
	w := newOutboxWorld(t)
	w.stopped(t)
	for range recordTries + 1 {
		w.awayRunner(t).drainOutbox(context.Background())
	}
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox while control is away, want 1", n)
	}
}

// setOpened makes t_1's entry say it entered the outbox at when.
func (w *outboxWorld) setOpened(t *testing.T, when time.Time) {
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
	if e.Opened.IsZero() {
		t.Fatal("the entry keeps no time it entered the outbox")
	}
	e.Opened = when
	if b, err = json.Marshal(e); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// An attempt control still lacks part of OutboxMaxAge after it entered is
// given up; a younger one is kept (Codex t_fe74a2e9e4eb62cb: no age cap).
func TestOutboxGivesUpAnAttemptPastItsAge(t *testing.T) {
	w := newOutboxWorld(t)
	w.stopped(t)
	w.setOpened(t, time.Now().Add(-OutboxMaxAge+time.Hour))
	w.awayRunner(t).drainOutbox(context.Background())
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox before their age ran out, want 1", n)
	}
	w.setOpened(t, time.Now().Add(-OutboxMaxAge-time.Hour))
	// A runner that starts to leave while it sends decides nothing.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.runner(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
		w.WriteHeader(http.StatusServiceUnavailable)
	}), nil).drainOutbox(ctx)
	if n := w.entries(t); n != 1 {
		t.Fatalf("%d attempts in the outbox after a leaving runner's pass, want 1", n)
	}
	w.awayRunner(t).drainOutbox(context.Background())
	if n := w.entries(t); n != 0 {
		t.Fatalf("%d attempts in the outbox after their age ran out, want 0", n)
	}
}

// A full outbox starts no turn, with plain words, and drops nothing it holds
// (Codex t_fe74a2e9e4eb62cb: no size cap).
func TestOutboxFullStartsNoTurn(t *testing.T) {
	w := newOutboxWorld(t)
	r := w.awayRunner(t)
	for i := range OutboxMaxEntries {
		if err := os.WriteFile(filepath.Join(w.outbox, fmt.Sprintf("att_x%d.json", i)), []byte(`{}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if why := r.openOutbox(ownAttempt(r)); why != OutboxFull {
		t.Fatalf("a full outbox said %q, want OutboxFull", why)
	}
	if n := w.entries(t); n != OutboxMaxEntries {
		t.Fatalf("%d attempts in the outbox, want %d", n, OutboxMaxEntries)
	}
}

// A turn's final forward still sends when the runner's context has ended,
// as at a shutdown: the finish waits on it (Codex t_0348f68d5c0c5b80: the
// stop check in forward made deliver return before the finish).
func TestFinalForwardSendsAfterShutdown(t *testing.T) {
	w := newOutboxWorld(t)
	control := &fakeControl{events: map[string]bool{}}
	r := w.runner(t, control, nil)
	at := ownAttempt(r)
	r.registerAttempt(at)
	if why := r.openOutbox(at); why != "" {
		t.Fatal(why)
	}
	w.record(t, "call-1")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if took, answered := at.forward(ctx, "s1", true); !took || !answered {
		t.Fatalf("the final forward after shutdown: took %v, answered %v", took, answered)
	}
	control.mu.Lock()
	defer control.mu.Unlock()
	if !control.events["call-1"] {
		t.Fatal("the call did not reach control")
	}
}

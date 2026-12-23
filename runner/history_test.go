package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/staysup/agentbus/body"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/store"
)

// storeControl is a control whose record is a real store: a runner's record
// batches are stored in it, and its answer to what it lacks of a turn is the
// store's own (store.Lacks), as control's is (jobs/history.go).
type storeControl struct {
	mu  sync.Mutex
	st  *store.Store
	off bool // answers nothing it is sent
}

func newStoreControl(t *testing.T) *storeControl {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "control.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return &storeControl{st: st}
}

func (c *storeControl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.off {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	switch {
	case strings.HasSuffix(r.URL.Path, "/record"):
		var b jobs.RecordBatch
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, raw := range b.Events {
			var e event.Event
			if json.Unmarshal(raw, &e) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			e.Seq = 0
			if _, err := c.st.AppendOnce(e); err != nil {
				controlFails(w, http.StatusInternalServerError)
				return
			}
		}
		json.NewEncoder(w).Encode(jobs.RecordAck{Stored: len(b.Events)})
	case strings.HasSuffix(r.URL.Path, "/record/held"):
		var b jobs.HeldAsk
		if json.NewDecoder(r.Body).Decode(&b) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		l, err := c.st.Lacks(b.Session, b.Turn, store.TurnHolding{Events: b.Events, Calls: b.Calls, Replies: b.Replies})
		if err != nil {
			controlFails(w, http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(l)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// relayedTurn records turn of session in the runner's store w as a turn of a
// runner that holds no secret records it: its own turn.started and run.ended,
// and a model call its gateway recorded and kept, request and reply. Control
// st holds the call as its relay recorded it, under ids of its own, and the
// call's bodies, but not the turn's own events: the runner sends those.
func relayedTurn(t *testing.T, w, ctl *store.Store, session, turn string) {
	t.Helper()
	now := time.Now().UTC()
	x := "x-" + turn
	for _, e := range []event.Event{
		{ID: "ts-" + turn, Kind: event.TurnStarted, Session: session, Turn: turn, Time: now},
		{ID: "rq-" + turn, Kind: event.ModelRequested, Session: session, Turn: turn, Exchange: x, Time: now},
		{ID: "rs-" + turn, Kind: event.ModelResponded, Session: session, Turn: turn, Exchange: x, Time: now},
		{ID: "re-" + turn, Kind: event.RunEnded, Session: session, Turn: turn, Time: now},
	} {
		if _, _, err := w.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range []event.Event{
		{ID: "relay-rq-" + turn, Kind: event.ModelRequested, Session: session, Turn: turn, Exchange: x, Time: now},
		{ID: "relay-rs-" + turn, Kind: event.ModelResponded, Session: session, Turn: turn, Exchange: x, Time: now},
	} {
		if _, err := ctl.AppendOnce(e); err != nil {
			t.Fatal(err)
		}
	}
	for _, st := range []*store.Store{w, ctl} {
		if err := st.KeepCall(body.Call{Exchange: x, Session: session, Vendor: "anthropic", Time: now, Size: 2,
			Request: body.Request{Top: json.RawMessage(`{"model":"m"}`), Pieces: []body.Piece{
				{Kind: body.Message, Label: "user", JSON: json.RawMessage(`{"only":"` + turn + `"}`)},
				{Kind: body.Message, Label: "user", JSON: json.RawMessage(`{"shared":1}`)}}}}); err != nil {
			t.Fatal(err)
		}
		if err := st.KeepReply(body.Reply{Exchange: x, Status: 200, Stop: "end_turn", Time: now, Message: json.RawMessage(`{"reply":"` + turn + `"}`)}); err != nil {
			t.Fatal(err)
		}
	}
}

// eventsOf counts the events of (session, turn) in st.
func eventsOf(t *testing.T, st *store.Store, session, turn string) int {
	t.Helper()
	h, err := st.HoldingOf(session, turn)
	if err != nil {
		t.Fatal(err)
	}
	return len(h.Events) + len(h.Calls) + len(h.Replies)
}

// historyRunner is a runner of w under control c, which speaks protocol 15.
func (w *outboxWorld) historyRunner(t *testing.T, c http.Handler) *Runner {
	t.Helper()
	r := w.runner(t, c, nil)
	r.ctlProto.Store(jobs.ProtocolVersion)
	return r
}

// relayedAttempt is the attempt of turn t_1 of session s1 on r, a turn whose
// calls control's relay carried.
func relayedAttempt(r *Runner) *attempt {
	at := ownAttempt(r)
	at.a.OwnLogin = false
	return at
}

// Once control holds every event of a finished attempt, the runner's own
// store holds nothing of it: not its events, not its call's request or
// reply, and once swept no piece only that call named. A piece another
// turn's call still names stays.
func TestOutboxRemovesAConfirmedAttempt(t *testing.T) {
	w := newOutboxWorld(t)
	c := newStoreControl(t)
	r := w.historyRunner(t, c)
	relayedTurn(t, w.st, c.st, "s1", "t_0") // another turn of the session, which stays
	at := relayedAttempt(r)
	r.registerAttempt(at)
	r.openOutbox(at)
	relayedTurn(t, w.st, c.st, "s1", "t_1")
	if took, _ := at.forward(context.Background(), "s1", true); !took {
		t.Fatal("the turn's record was not taken")
	}
	before, _ := w.st.Count()
	r.endOutbox(context.Background(), at)
	r.unregisterAttempt(at)
	if n := eventsOf(t, w.st, "s1", "t_1"); n != 0 {
		t.Fatalf("the runner's store still holds %d events and bodies of the confirmed attempt", n)
	}
	if w.entries(t) != 0 {
		t.Fatal("the confirmed attempt is still in the outbox")
	}
	if n := eventsOf(t, w.st, "s1", "t_0"); n == 0 {
		t.Fatal("the session's other turn went with it")
	}
	r.reclaim()
	after, _ := w.st.Count()
	if before.Pieces-after.Pieces != 2 {
		t.Fatalf("%d pieces went, want 2: the call's own message and its reply", before.Pieces-after.Pieces)
	}
	if _, ok, _ := w.st.CallContext("x-t_0", true); !ok {
		t.Fatal("the other turn's call lost its request")
	}
	if c, _, _ := w.st.CallContext("x-t_0", true); len(c.Pieces) != 2 || c.Pieces[1].JSON == nil {
		t.Fatal("the other turn's call lost the piece it shares")
	}
}

// An attempt control has not confirmed stays in the runner's store, whole,
// and the runner that starts next sends it and only then removes it.
func TestOutboxKeepsAnUnconfirmedAttemptUntilARestartSendsIt(t *testing.T) {
	w := newOutboxWorld(t)
	c := newStoreControl(t)
	c.off = true
	first := w.historyRunner(t, c)
	at := relayedAttempt(first)
	first.registerAttempt(at)
	first.openOutbox(at)
	relayedTurn(t, w.st, c.st, "s1", "t_1")
	at.forward(context.Background(), "s1", false)
	first.endOutbox(context.Background(), at)
	first.unregisterAttempt(at)
	if n := eventsOf(t, w.st, "s1", "t_1"); n != 6 {
		t.Fatalf("the runner's store holds %d of the unconfirmed attempt's 4 events and 2 bodies", n)
	}
	if w.entries(t) != 1 {
		t.Fatal("the unconfirmed attempt left the outbox")
	}
	// The trim at the next start leaves it too: the outbox still names it.
	c.mu.Lock()
	c.off = false
	c.mu.Unlock()
	second := w.historyRunner(t, c)
	second.trim(context.Background())
	if n := eventsOf(t, w.st, "s1", "t_1"); n != 6 {
		t.Fatalf("the trim removed an attempt the outbox still sends (%d left)", n)
	}
	second.drainOutbox(context.Background())
	if _, found, _ := c.st.EventByID("s1", "t_1", "ts-t_1"); !found {
		t.Fatal("the next runner did not send the attempt's events")
	}
	if n := eventsOf(t, w.st, "s1", "t_1"); n != 0 {
		t.Fatalf("the runner's store still holds %d of the attempt once control confirmed it", n)
	}
}

// The trim at start removes a turn an older runner left only when control
// holds all of it: a turn control lacks even one event id of stays whole.
func TestTrimKeepsATurnControlLacksAnEventOf(t *testing.T) {
	w := newOutboxWorld(t)
	c := newStoreControl(t)
	relayedTurn(t, w.st, c.st, "s1", "t_held")
	relayedTurn(t, w.st, c.st, "s1", "t_short")
	// Control holds the runner's own events of t_held, and all but its
	// run.ended of t_short.
	for _, id := range []string{"ts-t_held", "re-t_held", "ts-t_short"} {
		turn := id[3:]
		e := event.Event{ID: id, Kind: event.TurnStarted, Session: "s1", Turn: turn, Time: time.Now().UTC()}
		if strings.HasPrefix(id, "re-") {
			e.Kind = event.RunEnded
		}
		if _, err := c.st.AppendOnce(e); err != nil {
			t.Fatal(err)
		}
	}
	r := w.historyRunner(t, c)
	r.trim(context.Background())
	if n := eventsOf(t, w.st, "s1", "t_held"); n != 0 {
		t.Fatalf("the trim left %d of a turn control holds whole", n)
	}
	if n := eventsOf(t, w.st, "s1", "t_short"); n != 6 {
		t.Fatalf("the trim left %d of 6 of a turn control lacks an event of", n)
	}
}

// Under a control that serves no history (protocol below 15), nothing is
// removed: the runner's own next turn reads it there.
func TestNothingIsRemovedUnderAnOlderControl(t *testing.T) {
	w := newOutboxWorld(t)
	c := newStoreControl(t)
	r := w.runner(t, c, nil)
	at := relayedAttempt(r)
	r.registerAttempt(at)
	r.openOutbox(at)
	relayedTurn(t, w.st, c.st, "s1", "t_1")
	at.forward(context.Background(), "s1", true)
	r.endOutbox(context.Background(), at)
	r.trim(context.Background())
	if n := eventsOf(t, w.st, "s1", "t_1"); n != 6 {
		t.Fatalf("%d of 6 left under a control of protocol 0", n)
	}
}

// A session's next turn reads its history through its own attempt, never
// through the earlier turn's attempt that is still finishing: control may
// already have ended that one (Fable t_359b32b5ad4e4b46 P1).
func TestHistoryReadsGoThroughTheRunningAttempt(t *testing.T) {
	w := newOutboxWorld(t)
	r := w.historyRunner(t, newStoreControl(t))
	first := relayedAttempt(r)
	r.registerAttempt(first)
	first.finishing.Store(true)
	if at := r.attemptOf("s1"); at != nil {
		t.Fatal("a finishing attempt serves its session's history reads")
	}
	next := relayedAttempt(r)
	next.job.Turn, next.job.ID, next.a.ID = "t_2", "job_2", "att_2"
	r.registerAttempt(next)
	for range 20 {
		if at := r.attemptOf("s1"); at != next {
			t.Fatal("a read of the session did not go through its running attempt")
		}
	}
}

// A turn of more than 2000 events goes to control in two asks. When two
// events of one kind and call fall in different asks and control got only
// one of them, nothing of the turn is removed: each event names the whole
// turn's count of its kind and call, so neither ask reads it as held
// (Fable t_878e27be46364e41).
func TestRemoveKeepsATurnSplitAcrossAsksWithAnUnsentEvent(t *testing.T) {
	w := newOutboxWorld(t)
	c := newStoreControl(t)
	now := time.Now().UTC()
	var mine, theirs []event.Event
	for i := range jobs.MaxHeld - 1 {
		e := event.Event{ID: fmt.Sprintf("e-%d", i), Kind: event.ContextAdded, Session: "s1", Turn: "t_long", Time: now}
		mine, theirs = append(mine, e), append(theirs, e)
	}
	// Events 1999 and 2000: one call's two tool requests, the first in the
	// first ask and the second in the next. Control's relay recorded one of
	// them, under an id of its own; the other was never sent.
	mine = append(mine,
		event.Event{ID: "tool-a", Kind: event.ToolRequested, Session: "s1", Turn: "t_long", Exchange: "x-long", Time: now},
		event.Event{ID: "tool-b", Kind: event.ToolRequested, Session: "s1", Turn: "t_long", Exchange: "x-long", Time: now})
	theirs = append(theirs, event.Event{ID: "relay-tool", Kind: event.ToolRequested, Session: "s1", Turn: "t_long", Exchange: "x-long", Time: now})
	if _, err := w.st.AppendOnceAll(mine); err != nil {
		t.Fatal(err)
	}
	if _, err := c.st.AppendOnceAll(theirs); err != nil {
		t.Fatal(err)
	}
	r := w.historyRunner(t, c)
	if _, why := r.removeHeld(context.Background(), "s1", "t_long"); why != keptLacks {
		t.Fatalf("a turn control lacks an event of: kept for %q, want %q", why, keptLacks)
	}
	if h, _ := w.st.HoldingOf("s1", "t_long"); len(h.Events) != jobs.MaxHeld+1 {
		t.Fatalf("the runner's store holds %d of the turn's %d events", len(h.Events), jobs.MaxHeld+1)
	}
}

// A sweep notes as swept only the removals it began after: a removal since
// leaves the next sweep due, and of two sweeps the later count stands
// (Fable t_a635151ef32d079a P3: a yes-or-no flag let a sweep that ended mark
// a newer removal swept).
func TestSweepLeavesALaterRemovalDue(t *testing.T) {
	w := newOutboxWorld(t)
	r := w.historyRunner(t, newStoreControl(t))
	r.removals.Store(3)
	if _, err := r.sweep(); err != nil {
		t.Fatal(err)
	}
	if r.swept.Load() != 3 {
		t.Fatalf("swept %d after a sweep that began at 3 removals", r.swept.Load())
	}
	r.removals.Add(1)
	if r.removals.Load() == r.swept.Load() {
		t.Fatal("a removal after the sweep is not due")
	}
	r.swept.Store(9)
	if _, err := r.sweep(); err != nil {
		t.Fatal(err)
	}
	if r.swept.Load() != 9 {
		t.Fatalf("an earlier sweep's count %d replaced a later one's 9", r.swept.Load())
	}
}

// A trim that fails leaves a sweep due, so reclaim tries again (CodeRabbit
// on the sweep fix, 2026-12-14: with equal counts at start, a failed first
// sweep was never tried again). Here the store cannot be read at all, so the
// trim stops at its first read; the same mark at its start keeps a sweep due
// when only the sweep fails.
func TestTrimThatFailsLeavesASweepDue(t *testing.T) {
	w := newOutboxWorld(t)
	r := w.historyRunner(t, newStoreControl(t))
	w.st.Close() // every sweep fails
	r.trim(context.Background())
	if r.removals.Load() == r.swept.Load() {
		t.Fatal("a trim that failed left no sweep due")
	}
}

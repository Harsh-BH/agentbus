package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/run"
	"github.com/staysup/agentbus/store"
	"github.com/staysup/agentbus/testwait"
)

// waitClock is a clock that stands still until the test moves it, so no wait
// here runs out by itself: only an event can end one.
type waitClock struct{ ns, reads atomic.Int64 }

func (c *waitClock) now() time.Time {
	defer c.reads.Add(1) // counted once the time is read
	return time.Unix(0, c.ns.Load())
}

func stillClock(e *env) *waitClock {
	c := &waitClock{}
	c.ns.Store(time.Now().UnixNano())
	e.api.cfg.Now = c.now
	return c
}

// waiting is how many reads wait now.
func waiting(e *env) int {
	e.api.turnWaits.mu.Lock()
	defer e.api.turnWaits.mu.Unlock()
	return e.api.turnWaits.n
}

func untilWaiting(t *testing.T, e *env, n int) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("%d reads waiting", n), func() bool { return waiting(e) == n })
}

type waitAnswer struct {
	code int
	body string
}

func (w waitAnswer) state(t *testing.T) string {
	t.Helper()
	var one OneTurn
	if w.code != http.StatusOK || json.Unmarshal([]byte(w.body), &one) != nil {
		t.Fatalf("the wait answered %d %s", w.code, w.body)
	}
	return one.Turn.State
}

// waitOn reads turn id with wait=25, on a goroutine of its own.
func waitOn(e *env, tok, id string) <-chan waitAnswer {
	out := make(chan waitAnswer, 1)
	go func() {
		code, body := getRaw(e, tok, "/api/v0/turns/"+id+"?wait=25")
		out <- waitAnswer{code, body}
	}()
	return out
}

// runs records turn id of session as working: a run of it is open.
func runs(t *testing.T, e *env, session, id string) {
	t.Helper()
	now := time.Now().UTC()
	appendAll(t, e.store,
		event.Event{ID: "s_" + id, Kind: event.TurnStarted, Time: now, Session: session, Turn: id, Text: "hi", Harness: "claude"},
		event.Event{ID: "r_" + id, Kind: event.RunStarted, Time: now, Session: session, Turn: id, Hold: "hold_" + id, Harness: "claude"})
}

// runEnd is the end of the run runs opened.
func runEnd(session, id string) event.Event {
	exit := 0
	return event.Event{ID: "x_" + id, Kind: event.RunEnded, Time: time.Now().UTC(), Session: session, Turn: id, Hold: "hold_" + id, ExitCode: &exit}
}

func TestTurnWaitQuery(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	runs(t, e, "s1", "t_1")
	for _, q := range []string{"wait=26", "wait=-1", "wait=", "wait=x", "wait=1.5", "wait=5&wait=5", "wait=99999999999999999999"} {
		if code, body := getRaw(e, token, "/api/v0/turns/t_1?"+q); code != http.StatusBadRequest || !strings.Contains(body, waitRefused) {
			t.Errorf("?%s: %d %s, want 400 saying the longest wait", q, code, body)
		}
	}
	if !strings.Contains(waitRefused, fmt.Sprint(MaxTurnWait)) {
		t.Errorf("the refusal %q does not name the longest wait, %d", waitRefused, MaxTurnWait)
	}
	if code, body := getRaw(e, token, "/api/v0/turns/t_1?wait=0"); (waitAnswer{code, body}).state(t) != "working" {
		t.Errorf("wait=0: %s", body)
	}
	if code, _ := getRaw(e, token, "/api/v0/turns/t_none?wait=25"); code != http.StatusNotFound {
		t.Errorf("a wait on no turn: %d, want 404", code)
	}
	if resp, body := do(t, e.req(t, "GET", "/api/v0/turns/t_1?wait=25", strings.NewReader("x"))); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("a wait with a body: %d %s, want 400", resp.StatusCode, body)
	}
	// Ended, and held for the person: both answer at once.
	appendAll(t, e.store, runEnd("s1", "t_1"))
	if s := testwait.Recv(t, "a wait on an ended turn", waitOn(e, token, "t_1")).state(t); s != "completed" {
		t.Errorf("an ended turn reads %s", s)
	}
	runs(t, e, "s1", "t_2")
	appendAll(t, e.store, event.Event{ID: "h_2", Kind: event.ApprovalRequested, Time: time.Now().UTC(), Session: "s1", Turn: "t_2", Approval: "ap_2"})
	if s := testwait.Recv(t, "a wait on a held turn", waitOn(e, token, "t_2")).state(t); s != "waiting-for-approval" {
		t.Errorf("a held turn reads %s", s)
	}
}

// A wait ends when its turn ends or is held, by the event alone (the clock
// stands still), and another turn's end leaves it waiting.
func TestTurnWaitHearsTheEndAndTheHold(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	runs(t, e, "s1", "t_1")
	runs(t, e, "s1", "t_2")
	runs(t, e, "s1", "t_3")
	ends, held := waitOn(e, token, "t_1"), waitOn(e, token, "t_2")
	untilWaiting(t, e, 2)
	appendAll(t, e.store, runEnd("s1", "t_3"))
	appendAll(t, e.store, event.Event{ID: "h_2", Kind: event.ApprovalRequested, Time: time.Now().UTC(), Session: "s1", Turn: "t_2", Approval: "ap_2"})
	if s := testwait.Recv(t, "the held turn's wait", held).state(t); s != "waiting-for-approval" {
		t.Errorf("the held turn reads %s", s)
	}
	select {
	case a := <-ends:
		t.Fatalf("a wait on a working turn answered: %+v", a)
	default:
	}
	appendAll(t, e.store, runEnd("s1", "t_1"))
	if s := testwait.Recv(t, "the ended turn's wait", ends).state(t); s != "completed" {
		t.Errorf("the ended turn reads %s", s)
	}
	untilWaiting(t, e, 0)
	if e.api.turnWaits.quiet != nil || len(e.api.turnWaits.open) != 0 {
		t.Error("the listener runs on with no one waiting")
	}
}

// A turn just sent, which no record holds yet, is waited for. Its agent's exit
// does not end the wait, since its job still runs: the job's end does.
func TestTurnWaitFromSentToItsJobsEnd(t *testing.T) {
	t.Parallel()
	e := newJobsEnv(t)
	stillClock(e)
	_, machine := e.folderRef(t, t.TempDir())
	r := e.signIn(t, &queue.Capabilities{Machine: machine})
	made, _, err := e.q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", Folder: "/x", Prompt: "hi"}, queue.Links{})
	if err != nil {
		t.Fatal(err)
	}
	got := waitOn(e, token, made.Turn)
	untilWaiting(t, e, 1)
	j, at, ok, _, err := e.q.Take(r.ID, time.Hour, queue.LaneInteractive)
	if err != nil || !ok || j.ID != made.ID {
		t.Fatalf("take: %v %v", ok, err)
	}
	if _, _, err := e.q.Start(r.ID, at.ID, at.Number, time.Hour); err != nil {
		t.Fatal(err)
	}
	runs(t, e, j.Session, j.Turn)
	appendAll(t, e.store, runEnd(j.Session, j.Turn))
	// The listener is past the agent's exit once it has ended a later turn's wait.
	runs(t, e, "other", "t_later")
	later := waitOn(e, token, "t_later")
	untilWaiting(t, e, 2)
	appendAll(t, e.store, runEnd("other", "t_later"))
	testwait.Recv(t, "the later turn's wait", later)
	select {
	case a := <-got:
		t.Fatalf("the wait ended with the agent, before the job: %+v", a)
	default:
	}
	if _, err := jobs.EndAs(e.store, e.q, r.ID, at.ID, at.Number, j, queue.Finish{Status: queue.Finished, Session: j.Session}); err != nil {
		t.Fatal(err)
	}
	if s := testwait.Recv(t, "the sent turn's wait", got).state(t); s != "completed" {
		t.Errorf("the sent turn reads %s", s)
	}
}

// A message offered to a working turn as a note is no turn: a wait on it is
// 404 at once, as a plain read is.
func TestTurnWaitOnAMessageOfferedAsANote(t *testing.T) {
	t.Parallel()
	e := newJobsEnv(t)
	stillClock(e)
	_, machine := e.folderRef(t, t.TempDir())
	r := e.signIn(t, &queue.Capabilities{Machine: machine})
	spec := queue.Spec{Session: ids.SessionID("s_note"), Harness: "claude", Folder: "/x", Prompt: "hi"}
	if _, _, err := e.q.Create(queue.DefaultTeam, queue.KindTurn, "", spec, queue.Links{}); err != nil {
		t.Fatal(err)
	}
	_, at, ok, _, err := e.q.Take(r.ID, time.Hour, queue.LaneInteractive)
	if err != nil || !ok {
		t.Fatalf("take: %v %v", ok, err)
	}
	if _, _, err := e.q.Start(r.ID, at.ID, at.Number, time.Hour); err != nil {
		t.Fatal(err)
	}
	note, _, err := e.q.Create(queue.DefaultTeam, queue.KindTurn, "", spec, queue.Links{})
	if err != nil || !note.Hidden() {
		t.Fatalf("the message is no note: steer %q %v", note.Links.Steer, err)
	}
	if a := testwait.Recv(t, "the wait on a note", waitOn(e, token, note.Turn)); a.code != http.StatusNotFound {
		t.Errorf("a wait on a note: %d %s, want 404", a.code, a.body)
	}
}

// No end is lost however it falls against the wait's first read: each turn
// ends as its wait comes in, with a clock that never ends a wait.
func TestTurnWaitMissesNoEnd(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	const n = 200
	for i := range n {
		runs(t, e, "s1", fmt.Sprintf("t_%d", i))
	}
	for i := range n {
		id := fmt.Sprintf("t_%d", i)
		got := make(chan waitAnswer, 1)
		go func() {
			rec := httptest.NewRecorder()
			e.api.ServeHTTP(rec, e.local("GET", "/api/v0/turns/"+id+"?wait=25", token))
			got <- waitAnswer{rec.Code, rec.Body.String()}
		}()
		if i%2 == 1 {
			runtime.Gosched()
		}
		appendAll(t, e.store, runEnd("s1", id))
		if s := testwait.Recv(t, "the wait on "+id, got).state(t); s != "completed" {
			t.Fatalf("%s reads %s", id, s)
		}
	}
}

// local is a request handed to the API with no connection under it.
func (e *env) local(method, path, tok string) *http.Request {
	r := httptest.NewRequest(method, "http://127.0.0.1:"+e.port+path, nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	return r
}

// The caller is checked before the wait and again before the answer.
func TestTurnWaitChecksTheCallerTwice(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	var mu sync.Mutex
	grants := map[string]run.Grant{
		"tok_ends":  {Session: "s1", Turn: "t_a", Root: "s1"},
		"tok_moves": {Session: "s1", Turn: "t_b", Root: "s1"},
		"tok_other": {Session: "s2", Turn: "t_c", Root: "s2"},
	}
	e.api.cfg.RunnerTokens = func(tok string) (run.Grant, bool) {
		mu.Lock()
		defer mu.Unlock()
		return fakeTurns(e.store, grants)(tok)
	}
	runs(t, e, "s1", "t_1")
	runs(t, e, "s2", "t_2")
	if a := testwait.Recv(t, "another session's wait", waitOn(e, "tok_other", "t_1")); a.code != http.StatusForbidden {
		t.Errorf("a turn token waits on a turn it may not read: %d %s, want 403", a.code, a.body)
	}
	key := makeKeyAs(t, e, token, "gone")
	revoked := waitOn(e, key.Key, "t_1")
	untilWaiting(t, e, 1)
	if code, raw := with(t, e, token, "DELETE", "/api/v0/keys/"+key.ID, ""); code != http.StatusNoContent {
		t.Fatalf("revoke: %d %s", code, raw)
	}
	if a := testwait.Recv(t, "the revoked key's wait", revoked); a.code != http.StatusUnauthorized {
		t.Errorf("a revoked key's wait: %d %s, want 401 at once", a.code, a.body)
	}
	ends, moves := waitOn(e, "tok_ends", "t_1"), waitOn(e, "tok_moves", "t_1")
	untilWaiting(t, e, 2)
	mu.Lock()
	delete(grants, "tok_ends")
	grants["tok_moves"] = run.Grant{Session: "s2", Turn: "t_b", Root: "s2"}
	mu.Unlock()
	appendAll(t, e.store, runEnd("s1", "t_1"))
	if a := testwait.Recv(t, "the ended token's wait", ends); a.code != http.StatusUnauthorized {
		t.Errorf("a token that ended while it waited: %d %s, want 401", a.code, a.body)
	}
	if a := testwait.Recv(t, "the moved token's wait", moves); a.code != http.StatusForbidden {
		t.Errorf("a token that lost its reach while it waited: %d %s, want 403", a.code, a.body)
	}
}

// A caller that goes away frees its wait.
func TestTurnWaitFreedWhenTheCallerGoes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	runs(t, e, "s1", "t_1")
	ctx, leave := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := http.DefaultClient.Do(e.req(t, "GET", "/api/v0/turns/t_1?wait=25", nil).WithContext(ctx)); err == nil {
			resp.Body.Close()
		}
	}()
	untilWaiting(t, e, 1)
	leave()
	testwait.Recv(t, "the caller to go", done)
	untilWaiting(t, e, 0)
}

// A wait whose request ends while its token still holds is answered all the
// same, with the turn as it stands: an app's step with no status would read as
// an empty 200, and the app's next step would run on it.
func TestTurnWaitAnswersARequestThatEnded(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	runs(t, e, "s1", "t_1")
	ctx, leave := context.WithCancel(context.Background())
	got := make(chan waitAnswer, 1)
	go func() {
		rec := &toolRecorder{header: http.Header{}}
		e.api.ServeHTTP(rec, e.local("GET", "/api/v0/turns/t_1?wait=25", token).WithContext(ctx))
		got <- waitAnswer{rec.code, rec.body.String()}
	}()
	untilWaiting(t, e, 1)
	leave()
	if s := testwait.Recv(t, "the ended request's answer", got).state(t); s != "working" {
		t.Errorf("the turn reads %s", s)
	}
	untilWaiting(t, e, 0)
}

// A stop ends every wait with its turn as it stands, and later ones do not wait.
func TestTurnWaitEndsWhenTheServiceStops(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	runs(t, e, "s1", "t_1")
	a, b := waitOn(e, token, "t_1"), waitOn(e, token, "t_1")
	untilWaiting(t, e, 2)
	e.api.EndTurnWaits()
	for _, got := range []<-chan waitAnswer{a, b, waitOn(e, token, "t_1")} {
		if s := testwait.Recv(t, "a wait to end with the service", got).state(t); s != "working" {
			t.Errorf("the turn reads %s", s)
		}
	}
}

// One key has MaxTurnWaitsEach waits and no more, a turn's token too, and
// others still wait. MaxTurnWaits reads wait at once on one listener. One past
// either limit is 429, which says the limit, but still reads a turn that ended.
func TestTurnWaitsAreBounded(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stillClock(e)
	runs(t, e, "s1", "t_1")
	runs(t, e, "s1", "t_2")
	appendAll(t, e.store, runEnd("s1", "t_2"))
	e.api.cfg.RunnerTokens = fakeTurns(e.store, map[string]run.Grant{"tok_turn": {Session: "s1", Turn: "t_a", Root: "s1"}})
	toks := []string{token, "tok_turn"}
	for i := len(toks) * MaxTurnWaitsEach; i < MaxTurnWaits; i += MaxTurnWaitsEach {
		toks = append(toks, makeKeyAs(t, e, token, fmt.Sprintf("k%d", i)).Key)
	}
	refused := func(tok, why string) {
		t.Helper()
		if a := testwait.Recv(t, "the wait past a limit", waitOn(e, tok, "t_1")); a.code != http.StatusTooManyRequests || !strings.Contains(a.body, why) {
			t.Errorf("a wait past a limit: %d %s, want 429 %q", a.code, a.body, why)
		}
	}
	all := make(chan waitAnswer, MaxTurnWaits)
	for i, tok := range toks {
		manyWaits(e, tok, "t_1", MaxTurnWaitsEach, all)
		untilWaiting(t, e, (i+1)*MaxTurnWaitsEach)
		refused(tok, tooManyOwn)
	}
	refused(makeKeyAs(t, e, token, "last").Key, tooManyWaits)
	for limit, text := range map[int]string{MaxTurnWaits: tooManyWaits, MaxTurnWaitsEach: tooManyOwn} {
		if !strings.Contains(text, fmt.Sprintf("(%d at most", limit)) {
			t.Errorf("%q does not name its limit, %d", text, limit)
		}
	}
	if s := testwait.Recv(t, "an ended turn past the bound", waitOn(e, token, "t_2")).state(t); s != "completed" {
		t.Errorf("an ended turn past the bound reads %s", s)
	}
	appendAll(t, e.store, runEnd("s1", "t_1"))
	for range MaxTurnWaits {
		if s := testwait.Recv(t, "every wait to answer", all).state(t); s != "completed" {
			t.Fatalf("a wait read %s", s)
		}
	}
	untilWaiting(t, e, 0)
	if n := len(e.api.turnWaits.by); n != 0 {
		t.Errorf("%d keys still counted with no one waiting", n)
	}
}

// manyWaits is n waits of tok on turn id, with no connection under them, each
// answered on out.
func manyWaits(e *env, tok, id string, n int, out chan<- waitAnswer) {
	for range n {
		go func() {
			rec := httptest.NewRecorder()
			e.api.ServeHTTP(rec, e.local("GET", "/api/v0/turns/"+id+"?wait=25", tok))
			out <- waitAnswer{rec.Code, rec.Body.String()}
		}()
	}
}

// BenchmarkRecordWithTurnWaits is what one write to the record costs with no
// read waiting and with MaxTurnWaits of them, each on a turn the write is not of.
func BenchmarkRecordWithTurnWaits(b *testing.B) {
	for _, n := range []int{0, MaxTurnWaits} {
		b.Run(fmt.Sprintf("waits=%d", n), func(b *testing.B) {
			st, err := store.Open(filepath.Join(b.TempDir(), "events.db"))
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			keys := keysOf(token)
			var toks []string
			for i := 0; i < n; i += MaxTurnWaitsEach {
				toks = append(toks, fmt.Sprintf("tok_%d", i))
				if _, _, err := keys.CreateKey(queue.DefaultTeam, fmt.Sprintf("k%d", i), false, "direct", "", HashOf(toks[len(toks)-1]), time.Now()); err != nil {
					b.Fatal(err)
				}
			}
			a, err := New(Config{Store: st, Keys: keys, Port: "1", BaseURL: "http://127.0.0.1:1"})
			if err != nil {
				b.Fatal(err)
			}
			e := &env{api: a, store: st, port: "1"}
			stillClock(e)
			if _, _, err := st.Append(event.Event{ID: "s", Kind: event.TurnStarted, Time: time.Now(), Session: "s1", Turn: "t_1", Harness: "claude"}); err != nil {
				b.Fatal(err)
			}
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			all := make(chan waitAnswer, n)
			for _, tok := range toks {
				manyWaits(e, tok, "t_1", MaxTurnWaitsEach, all)
			}
			for waiting(e) != n {
				runtime.Gosched()
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			b.ResetTimer()
			for i := range b.N {
				if _, _, err := e.store.Append(event.Event{ID: fmt.Sprintf("m_%d_%d", n, i), Kind: event.ModelRequested, Time: time.Now(), Session: "s2", Turn: "t_2"}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if n > 0 {
				b.ReportMetric(float64(after.HeapInuse+after.StackInuse-before.HeapInuse-before.StackInuse)/float64(n), "B/wait")
			}
			e.api.EndTurnWaits()
			for range n {
				<-all
			}
		})
	}
}

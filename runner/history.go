package runner

// A runner reads its sessions' history from control (runner protocol 15).
// Control's record is the one source of truth (AGENTS.md); this runner's own
// store is where its turns are recorded first, and it removes a finished turn
// once control holds it whole (outbox.go). So every read of a session's
// earlier turns goes to control: own replay's (replay.Source), and a turn
// start's (run.History: how the turn continues the session, and the text of
// its earlier turns). Only the turn running now is read here, from this
// runner's own store, which records it first: control holds it only as it is
// sent. That is Temporal's shape: a worker fetches a workflow's history from
// its server and keeps no history of its own.
//
// A read goes through the attempt of its session that this runner holds now
// (POST /api/v0/runner/attempts/{id}/read), so control answers only for that
// session. Under a control older than 15, or with no attempt of the session
// here, everything is read from this runner's store, as before: such a
// control does not serve the reads, and this runner removes nothing then.
//
// Nothing read from control is kept here. Own replay keeps in memory what it
// built for a turn, and History.Done, called when the turn's attempt ends,
// has it dropped (replay.Replayer.Forget), so nothing outlives its turn.

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"

	"github.com/staysup/agentbus/body"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/run"
	"github.com/staysup/agentbus/store"
)

// History is a runner's reader of its sessions' history: control's record
// for the earlier turns, this runner's store for the turn running now. It is
// made before its runner (NewHistory), since own replay and the engine are
// made first, and reads only this runner's store until Use.
type History struct {
	local *store.Store

	mu sync.RWMutex
	r  *Runner
	// done are told when a turn's attempt ended here (OnDone).
	done []func(session, turn string)

	xmu sync.Mutex
	// remote are the calls of earlier turns read from control, each with the
	// session it is of and the turn that read it: a call's request and reply
	// are read where its turn was.
	remote map[string]remoteCall
}

// NewHistory is a History of local, this runner's store.
func NewHistory(local *store.Store) *History {
	return &History{local: local, remote: map[string]remoteCall{}}
}

// remoteCall is a call read from control: its session, and the turn that
// read it (History.Done).
type remoteCall struct{ session, by string }

// Use reads through r from now on.
func (h *History) Use(r *Runner) {
	h.mu.Lock()
	h.r = r
	h.mu.Unlock()
	r.hist = h
}

// OnDone adds f, told each turn whose attempt ended here.
func (h *History) OnDone(f func(session, turn string)) {
	h.mu.Lock()
	h.done = append(h.done, f)
	h.mu.Unlock()
}

// Done is told the attempt of (session, turn) ended here: what was read for
// it goes.
func (h *History) Done(session, turn string) {
	h.xmu.Lock()
	for x, c := range h.remote {
		if c.session == session && c.by == turn {
			delete(h.remote, x)
		}
	}
	h.xmu.Unlock()
	h.mu.RLock()
	done := append([]func(string, string){}, h.done...)
	h.mu.RUnlock()
	for _, f := range done {
		f(session, turn)
	}
}

// ErrControlRead is why a read of control's record failed. A turn that needs
// it does not start (run.Engine refuses it in these words).
var ErrControlRead error = &run.Refusal{Status: http.StatusServiceUnavailable,
	Msg: "control's record of this session could not be read, so the turn did not start; check that the runner reaches control, then send it again"}

// readLimit bounds a read's reply: a call's whole request, as large as a
// model's window, base64 (gateway/bodies.go keeps at most 64 MiB at once).
const readLimit = 128 << 20

// at is the attempt a read of (session, turn) goes to control through, or nil
// when it is read here: under a control that serves no history, for a session
// no attempt here holds, and for the turn the attempt runs now.
func (h *History) at(session, turn string) *attempt {
	h.mu.RLock()
	r := h.r
	h.mu.RUnlock()
	if r == nil || !r.controlServesHistory() {
		return nil
	}
	at := r.attemptOf(session)
	if at == nil || (turn != "" && turn == at.job.Turn) {
		return nil
	}
	return at
}

// read asks control one read through at. While the attempt runs here, a
// read control does not answer waits for control by the runner's one rule
// (awaitControl): until control answers, the attempt is no longer control's,
// the person stops the job or the runner stops; a reply that will not get
// better ends it after recordTries. A turn set up, or a call made, while
// control restarts reads its history once control is back.
func (h *History) read(at *attempt, q jobs.HistoryRead) (jobs.HistoryAnswer, error) {
	q.Number, q.Protocol = at.a.Number, jobs.ProtocolVersion
	var a jobs.HistoryAnswer
	r := at.r
	var status int
	var err error
	said := false
	try := func(ctx context.Context) verdict {
		a = jobs.HistoryAnswer{}
		var e controlError
		status, err = callLimit(ctx, r.cfg.HTTP, r.cfg.Queue+"/api/v0/runner/attempts/"+at.a.ID+"/read", r.token, q, &a, &e, readLimit)
		v := verdictOf(status, err, &e)
		if v == noAnswer && !said {
			said = true
			r.cfg.Logf("history.read_waits op=%s session=%s status=%d", q.Op, q.Session, status)
		}
		return v
	}
	if at.run != nil {
		at.awaitControl(at.run, try)
	} else {
		try(context.Background())
	}
	if err != nil || status != http.StatusOK {
		r.cfg.Logf("history.read_failed op=%s session=%s status=%d", q.Op, q.Session, status)
		return a, ErrControlRead
	}
	return a, nil
}

// readInto asks control one read through at and decodes its value into v:
// found says the record holds it (for a read that has one).
func (h *History) readInto(at *attempt, q jobs.HistoryRead, v any) (found bool, err error) {
	a, err := h.read(at, q)
	if err != nil {
		return false, err
	}
	if len(a.Value) > 0 && json.Unmarshal(a.Value, v) != nil {
		return false, ErrControlRead
	}
	return a.Found, nil
}

// exchangeAt is the attempt a read of call x goes to control through: x is a
// call of an earlier turn read from control.
func (h *History) exchangeAt(x string) *attempt {
	h.xmu.Lock()
	c, ok := h.remote[x]
	h.xmu.Unlock()
	if !ok {
		return nil
	}
	return h.at(c.session, "")
}

// TurnStart implements replay.Source.
func (h *History) TurnStart(session, turn string) (string, string, bool, bool, error) {
	at := h.at(session, turn)
	if at == nil {
		return h.local.TurnStart(session, turn)
	}
	var t jobs.TurnStartValue
	found, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTurnStart, Session: session, Turn: turn}, &t)
	return t.Prompt, t.ReplayFrom, t.Transcript, found, err
}

// TurnBudget implements replay.Source.
func (h *History) TurnBudget(session, turn string) (float64, bool, error) {
	at := h.at(session, turn)
	if at == nil {
		return h.local.TurnBudget(session, turn)
	}
	var share float64
	found, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTurnBudget, Session: session, Turn: turn}, &share)
	return share, found, err
}

// SessionTurns implements replay.Source.
func (h *History) SessionTurns(session string) ([]string, error) {
	at := h.at(session, "")
	if at == nil {
		return h.local.SessionTurns(session)
	}
	var turns []string
	_, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadSessionTurns, Session: session}, &turns)
	return turns, err
}

// TurnCalls implements replay.Source. The calls of a turn read from control
// are read from control too (CallContext, Reply).
func (h *History) TurnCalls(session, turn string) ([]store.Call, error) {
	at := h.at(session, turn)
	if at == nil {
		return h.local.TurnCalls(session, turn)
	}
	var calls []store.Call
	if _, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTurnCalls, Session: session, Turn: turn}, &calls); err != nil {
		return nil, err
	}
	h.xmu.Lock()
	for _, c := range calls {
		h.remote[c.Exchange] = remoteCall{session: session, by: at.job.Turn}
	}
	h.xmu.Unlock()
	return calls, nil
}

// yes reads a yes or no of (session, turn), here or from control.
func (h *History) yes(op, session, turn string, local func(string, string) (bool, error)) (bool, error) {
	at := h.at(session, turn)
	if at == nil {
		return local(session, turn)
	}
	var v bool
	_, err := h.readInto(at, jobs.HistoryRead{Op: op, Session: session, Turn: turn}, &v)
	return v, err
}

// TurnIncomplete implements replay.Source.
func (h *History) TurnIncomplete(session, turn string) (bool, error) {
	return h.yes(jobs.ReadTurnIncomplete, session, turn, h.local.TurnIncomplete)
}

// TurnClosed implements replay.Source.
func (h *History) TurnClosed(session, turn string) (bool, error) {
	return h.yes(jobs.ReadTurnClosed, session, turn, h.local.TurnClosed)
}

// TurnNotes implements replay.Source.
func (h *History) TurnNotes(session, turn string) ([]store.GivenNote, error) {
	at := h.at(session, turn)
	if at == nil {
		return h.local.TurnNotes(session, turn)
	}
	var notes []store.GivenNote
	_, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTurnNotes, Session: session, Turn: turn}, &notes)
	return notes, err
}

// TurnEnd implements replay.Source.
func (h *History) TurnEnd(session, turn string) (store.TurnEnd, error) {
	at := h.at(session, turn)
	if at == nil {
		return h.local.TurnEnd(session, turn)
	}
	var e store.TurnEnd
	_, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTurnEnd, Session: session, Turn: turn}, &e)
	return e, err
}

// TurnRan implements replay.Source.
func (h *History) TurnRan(session, turn string) (store.Ran, error) {
	at := h.at(session, turn)
	if at == nil {
		return h.local.TurnRan(session, turn)
	}
	var ran store.Ran
	_, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTurnRan, Session: session, Turn: turn}, &ran)
	return ran, err
}

// CallContext implements replay.Source.
func (h *History) CallContext(exchange string, full bool) (store.CallContext, bool, error) {
	at := h.exchangeAt(exchange)
	if at == nil {
		return h.local.CallContext(exchange, full)
	}
	var c jobs.HistoryCall
	found, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadCallContext, Session: at.job.Session, Exchange: exchange, Full: full}, &c)
	if err != nil || !found {
		return store.CallContext{}, false, err
	}
	return c.Context(), true, nil
}

// Reply implements replay.Source.
func (h *History) Reply(exchange string) (body.Reply, bool, error) {
	at := h.exchangeAt(exchange)
	if at == nil {
		return h.local.Reply(exchange)
	}
	var rep jobs.HistoryReply
	found, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadReply, Session: at.job.Session, Exchange: exchange}, &rep)
	if err != nil || !found {
		return body.Reply{}, false, err
	}
	return rep.Body(), true, nil
}

// Continuation implements run.History. A session's folder is this runner's,
// never control's (which keeps none of another machine, jobs/record.go): it
// is the folder this runner placed the attempt in, from its job.
func (h *History) Continuation(session string) (store.Continuation, error) {
	at := h.at(session, "")
	if at == nil {
		return h.local.Continuation(session)
	}
	var c store.Continuation
	if _, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadContinuation, Session: session}, &c); err != nil {
		return store.Continuation{}, err
	}
	at.mu.Lock()
	if at.folder != "" {
		c.Folder = at.folder
	}
	if at.ref != "" {
		c.FolderRef = at.ref
	}
	at.mu.Unlock()
	return c, nil
}

// UsedReplay implements run.History.
func (h *History) UsedReplay(session string) (bool, error) {
	at := h.at(session, "")
	if at == nil {
		return h.local.UsedReplay(session)
	}
	var v bool
	_, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadUsedReplay, Session: session}, &v)
	return v, err
}

// Transcript implements run.History.
func (h *History) Transcript(session string) ([]store.TranscriptTurn, error) {
	at := h.at(session, "")
	if at == nil {
		return h.local.Transcript(session)
	}
	var turns []store.TranscriptTurn
	_, err := h.readInto(at, jobs.HistoryRead{Op: jobs.ReadTranscript, Session: session}, &turns)
	return turns, err
}

// attemptOf is the attempt of session this runner runs now, or nil. An
// attempt whose finish has begun is not one: its job may have ended on
// control, which then refuses its reads, and the session's next turn, which
// may already be registered while the earlier one still sends its record,
// reads through its own (Fable t_359b32b5ad4e4b46 P1: the map's order picked
// either, so the next turn's reads failed, or were filed under the earlier
// turn and dropped when it ended).
func (r *Runner) attemptOf(session string) *attempt {
	if session == "" {
		return nil
	}
	r.attemptsMu.Lock()
	defer r.attemptsMu.Unlock()
	for _, at := range r.attempts {
		if at.job.Session == session && !at.finishing.Load() {
			return at
		}
	}
	return nil
}

// controlServesHistory says control speaks runner protocol 15 or later: it
// serves a session's history, and says what it lacks of a turn.
func (r *Runner) controlServesHistory() bool {
	return r.ctlProto.Load() >= 15
}

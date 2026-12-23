package api

// A turn as the API answers it. The record (package store) holds what a turn
// did once it started; the queue holds the turn from the moment it is asked
// for. GET /api/v0/turns and /turns/{id} join
// the two, so one turn id answers in every state: submitted, working,
// waiting-for-approval, completed, failed or canceled. AgentBus sets each.

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// Turn is one turn: what the record says of it, and what its job adds.
type Turn struct {
	store.Turn
	// Prompt and Reply are the whole text, served only by GET /api/v0/turns/{id}
	// (the single turn), read from the record at request time. The turn list
	// leaves them empty: it carries facts only.
	Prompt string `json:"prompt,omitempty" doc:"Only on GET /api/v0/turns/{id}: the person's whole words from the turn's turn.started. Absent on the turn list, and absent here when the turn has no prompt text. For a queued turn it is the prompt it was asked with."`
	Output string `json:"output,omitempty" doc:"Only on GET /api/v0/turns/{id}, for a turn with no model (agent shell) once it ended: the end of what its command line wrote to stdout and stderr together, at most 16 KiB, from its run.ended. output_bytes says how much it wrote in all. Absent on the turn list, and for any other turn."`
	Reply  string `json:"reply,omitempty" doc:"Only on GET /api/v0/turns/{id}: the whole text of the reply to the turn's last model call, read from the record. A side call (side on its events, such as a harness's check of a command) is never that call, so its text is never the reply. Absent on the turn list, and absent here while that reply has not come, when it carried no text, or when the turn has no calls."`
	// Replies are every answer the turn gave, oldest first (store.TurnAnswers).
	Replies []store.Answer `json:"replies,omitempty" doc:"Only on GET /api/v0/turns/{id}: every answer the turn gave, oldest first, each with its whole text and the time of its turn.completed. A side call ends nothing, so it gives no answer. A turn can answer more than once, as when Claude Code resumes after its own background command ends; reply is the last answer's text once the turn has ended. Absent on the turn list, and absent here until the turn has answered."`
	Kind    string         `json:"kind" doc:"turn. (B15: review is a normal turn — a review_turn app — not a kind of its own.)"`
	Asked   *time.Time     `json:"asked,omitempty" doc:"When the turn was asked for. Absent for a turn this service did not run."`
	Ahead   int            `json:"ahead,omitempty" doc:"For a queued turn: how many jobs are ahead of it in its workspace's lane, as POST /api/v0/turns describes. Absent when nothing in the lane is ahead."`
	// NotBefore is the job's, while it is queued and no runner has taken it.
	NotBefore *time.Time `json:"not_before,omitempty" doc:"For a queued turn with a start time, such as one that continues a turn whose vendor could not be reached: the turn starts no earlier than this. Past it and still queued, it waits as any turn does. Absent when it has no start time, and once a runner took it or it ended."`
}

// TurnList is a page of turns.
type TurnList struct {
	Store string `json:"store" doc:"The store id. Send it back as store."`
	Seq   int64  `json:"seq" doc:"The seq the list was computed at. Send it back as after to stream from here."`
	Turns []Turn `json:"turns" doc:"The first page: the queued turns, then the turns that started, newest first. Later pages: started turns only. A turn that ended before it started is among the started turns, by when it was asked for, on one page only; it does not count toward limit."`
	// NextBefore is the before for the next, older page.
	NextBefore *int64 `json:"next_before" doc:"The before for the next, older page, or null when there are no older turns. A page stops at limit turns or at 4 MiB of rows, whichever comes first."`
}

// OneTurn is the answer to GET /api/v0/turns/<id>.
type OneTurn struct {
	Store string `json:"store" doc:"The store id. Send it back as store."`
	Seq   int64  `json:"seq" doc:"The seq the turn was computed at. Send it back as after to stream from here."`
	Turn  Turn   `json:"turn"`
}

const (
	defaultTurnLimit = 100
	maxTurnLimit     = 1000
)

// turnSession is the session a job's turn runs in. B15: with the review kind
// gone, every turn job runs in its own session.
func turnSession(j queue.Job) string {
	return j.Session
}

// view is t with what its job adds. j is nil for a turn no job of this
// service ran. held is the turns with a call held for a person now
// (store.HeldTurns), read once for a page.
func (a *API) view(t store.Turn, j *queue.Job, held map[string]bool) Turn {
	v := Turn{Turn: t, Kind: queue.KindTurn}
	if j == nil {
		v.State = withHeld(v.State, v.ID, held)
		return v
	}
	v.Kind = j.Kind
	asked := j.Created
	v.Asked = &asked
	// One rule: a turn runs until its job has ended, unless it was stopped.
	// The record says a turn ended when its agent exits; its job ends a
	// moment later, once its runner has reported its changes. Until then the
	// turn reads running, so a client that waits for an end can apply or
	// review at once. A stopped turn reads stopped once its tree has ended,
	// as the stop says; but one with a time limit that no person stopped
	// may have been stopped by its limit, so it reads running until its job
	// says how it ended, and never canceled on its way to failed (#487).
	limitStop := j.Spec.TimeLimit > 0 && !j.CancelRequested
	if j.Ended == nil && v.State != queue.TurnSubmitted && (v.State != queue.TurnCanceled || limitStop) {
		v.State, v.Ended = queue.TurnWorking, nil
	}
	// Once its job has ended, how the turn ended is the job's: control
	// decides it once, as the job ends (runner/lease.go), and the record's
	// run.ended says only how the agent ended. A turn whose agent finished
	// but whose changes control never got ended failed, and reads so.
	if j.Ended != nil && j.Kind == queue.KindTurn {
		if s := queue.TurnState(j.State); s != v.State && (s == queue.TurnCompleted || s == queue.TurnFailed || s == queue.TurnCanceled) {
			v.State = s
			if v.Ended == nil {
				v.Ended = j.Ended
			}
			if s == queue.TurnFailed && v.Error == "" {
				res, _ := queue.ReadResult(j.Result)
				v.Error = firstNonEmpty(firstNonEmpty(res.Error, res.Refused), j.Reason)
			}
		}
		// A turn its time limit ended says so, in fixed wording, whatever
		// its agent said as it was stopped.
		if j.State == queue.Failed && j.Reason == queue.ReasonTimeout {
			v.State, v.Error = queue.TurnFailed, queue.TimedOutWhy(j.Spec.TimeLimit)
		}
	}
	if j.Ended == nil {
		v.State = withHeld(v.State, v.ID, held)
	}
	return v
}

// withHeld is state as a turn with a call held for a person shows it:
// waiting-for-approval while it works (A2A's auth-required). AgentBus sets
// it, from the record's held calls (store.HeldTurns), so it holds exactly
// as long as the call is held. Any other state is as it is.
func withHeld(state, turn string, held map[string]bool) string {
	if held[turn] && state == queue.TurnWorking {
		return queue.TurnWaitingForApproval
	}
	return state
}

// jobState is the state of turn job j now, as its view shows it: the
// queue's, or waiting-for-approval while a call of it is held and it has
// not ended. A session's state is its latest
// turn's, read so.
func jobState(j queue.Job, held map[string]bool) string {
	s := queue.TurnState(j.State)
	if j.Ended == nil {
		s = withHeld(s, j.Turn, held)
	}
	return s
}

// foundRef is the turn findTurn found, by its session: the record's, else
// its job's. findTurn always gives one of them.
func foundRef(rec *store.Turn, j *queue.Job) store.TurnRef {
	if rec != nil {
		return store.TurnRef{Session: rec.Session, Turn: rec.ID}
	}
	return store.TurnRef{Session: turnSession(*j), Turn: j.Turn}
}

// waiting is the turn of a job whose turn has not started: queued, or ended
// before it started, with why.
func (a *API) waiting(j queue.Job, held map[string]bool) Turn {
	sp := j.Spec
	// No started: it has not started. asked says when it was asked for.
	t := store.Turn{ID: j.Turn, Session: turnSession(j), Harness: sp.Harness, AgentID: sp.AgentID, Model: sp.Model,
		State: queue.TurnState(j.State), Message: j.Links.Message}
	// Who asked for it, as its turn.started will say once it starts. The
	// job id stays out: it is the queue's, not the API's.
	switch l := j.Links; {
	case l.Retry != nil:
		t.Origin = &event.Origin{Kind: event.OriginRetry, Session: turnSession(j), Turn: l.Retry.Of}
	case l.ResultOf != nil:
		t.Origin = &event.Origin{Kind: event.OriginResult, Session: l.ResultOf.Session, Turn: l.ResultOf.Turn,
			TurnKind: l.ResultOf.Kind, Agent: l.ResultOf.Agent, ReplyTo: l.ResultOf.ReplyTo}
	case l.Chain != nil && l.Chain.By != "":
		t.Origin = &event.Origin{Kind: event.OriginAsked, Session: l.Chain.BySession, Turn: l.Chain.By}
	}
	if j.Ended != nil {
		t.Ended = j.Ended
		res, _ := queue.ReadResult(j.Result)
		t.Error = firstNonEmpty(res.Refused, res.Error)
		if t.State == queue.TurnCanceled {
			t.Stopped = true
		}
	}
	v := a.view(t, &j, held)
	if j.State == queue.Queued && j.Kind == queue.KindTurn {
		v.Ahead, _ = a.turnsAhead(j.ID)
		if !j.Taken {
			v.NotBefore = j.NotBefore
		}
	}
	return v
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// started says the job's turn has started: its record holds it.
func started(j queue.Job) bool { return startedTurn(j) != "" }

// GET /api/v0/turns: a page of turns, newest first.
func (a *API) turns(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	tq := store.TurnQuery{Limit: defaultTurnLimit}
	tq.Session = q.Get("session")
	if q.Has("before") {
		n, err := strconv.ParseInt(q.Get("before"), 10, 64)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "before must be a whole number, 1 or more")
			return
		}
		tq.Before = n
	}
	if q.Has("limit") {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > maxTurnLimit {
			writeError(w, http.StatusBadRequest, "limit must be from 1 to 1000")
			return
		}
		tq.Limit = n
	}
	list, err := a.cfg.Store.Turns(tq)
	if err != nil {
		a.internal(w)
		return
	}
	out := TurnList{Store: list.Store, Seq: list.Seq, Turns: []Turn{}, NextBefore: list.NextBefore}
	var queued []queue.Job
	if a.cfg.Queue != nil && tq.Before == 0 {
		waiting, err := a.cfg.Queue.Waiting(queue.DefaultTeam)
		if err != nil {
			a.internal(w)
			return
		}
		for _, j := range waiting {
			if !started(j) && (tq.Session == "" || turnSession(j) == tq.Session) {
				queued = append(queued, j)
			}
		}
	}
	jobs := map[string]queue.Job{}
	if a.cfg.Queue != nil && len(list.Turns) > 0 {
		ids := make([]string, len(list.Turns))
		for i, t := range list.Turns {
			ids[i] = t.ID
		}
		if jobs, err = a.cfg.Queue.JobsByTurns(queue.DefaultTeam, ids); err != nil {
			a.internal(w)
			return
		}
	}
	never, err := a.neverStarted(tq, list)
	if err != nil {
		a.internal(w)
		return
	}
	// The held calls of the page's turns, read once for the page: a turn's
	// waiting-for-approval.
	turns := make([]store.TurnRef, 0, len(queued)+len(list.Turns)+len(never))
	for _, j := range queued {
		turns = append(turns, store.TurnRef{Session: turnSession(j), Turn: j.Turn})
	}
	for _, t := range list.Turns {
		turns = append(turns, store.TurnRef{Session: t.Session, Turn: t.ID})
	}
	for _, j := range never {
		turns = append(turns, store.TurnRef{Session: turnSession(j), Turn: j.Turn})
	}
	held, err := a.cfg.Store.HeldTurns(turns)
	if err != nil {
		a.internal(w)
		return
	}
	for _, j := range queued {
		out.Turns = append(out.Turns, a.waiting(j, held))
	}
	for _, t := range list.Turns {
		// A turn that ended before it started goes where it was asked for,
		// among the turns that started.
		for len(never) > 0 && never[0].Created.After(t.Started) {
			out.Turns = append(out.Turns, a.waiting(never[0], held))
			never = never[1:]
		}
		var jp *queue.Job
		if j, ok := jobs[t.ID]; ok && turnSession(j) == t.Session {
			jp = &j
		}
		out.Turns = append(out.Turns, a.view(t, jp, held))
	}
	for _, j := range never {
		out.Turns = append(out.Turns, a.waiting(j, held))
	}
	writeJSON(w, http.StatusOK, out)
}

// neverStarted is the jobs whose turn ended before it started, such as a
// turn stopped while queued, that belong on this page of started turns. A
// page holds those asked for before the earliest start of every newer page's
// turns (to), and, when older pages follow, at or after the earliest start of
// this page's turns and every newer one (from). Pages go down by seq, and a
// later turn can have an earlier clock, so both bounds are minimums over all
// turns from the page's oldest up: each only moves back in time from page to
// page, and each such turn is on exactly one page. The record holds no such
// turn; the queue does.
func (a *API) neverStarted(tq store.TurnQuery, list store.TurnList) ([]queue.Job, error) {
	if a.cfg.Queue == nil {
		return nil, nil
	}
	var from, to time.Time
	if tq.Before > 0 {
		t, ok, err := a.cfg.Store.FirstStartSince(tq.Session, tq.Before)
		if err != nil {
			return nil, err
		}
		if ok {
			to = t
		}
	}
	if list.NextBefore != nil {
		t, ok, err := a.cfg.Store.FirstStartSince(tq.Session, list.Turns[len(list.Turns)-1].StartedSeq)
		if err != nil {
			return nil, err
		}
		if ok {
			from = t
		}
	}
	return a.cfg.Queue.NeverStarted(queue.DefaultTeam, tq.Session, from, to)
}

// GET /api/v0/turns/<id>: one turn, in any state. session picks one
// session's turn: the same turn id can be in two. Without it the newest is
// answered. wait holds the read until the turn ends (turnwait.go).
func (a *API) getTurn(w http.ResponseWriter, r *http.Request, id string) {
	if !a.waitForTurn(w, r, id) {
		return
	}
	t, found, err := a.oneTurn(w, r, id)
	if err != nil || !found {
		return
	}
	list := a.cfg.Store
	writeJSON(w, http.StatusOK, OneTurn{list.ID(), list.Last(), t})
}

// oneTurn reads turn id, as its session query picks it. It has answered when
// err is set or found is false.
func (a *API) oneTurn(w http.ResponseWriter, r *http.Request, id string) (Turn, bool, error) {
	rec, j, ok := a.findTurn(w, r, id)
	if !ok {
		return Turn{}, false, nil
	}
	held, err := a.cfg.Store.HeldTurns([]store.TurnRef{foundRef(rec, j)})
	if err != nil {
		a.internal(w)
		return Turn{}, false, err
	}
	if rec == nil {
		v := a.waiting(*j, held)
		// A queued turn has no record yet: its whole prompt is the one it was
		// asked with, from the job's spec.
		v.Prompt = j.Spec.Prompt
		return v, true, nil
	}
	v := a.view(*rec, j, held)
	// The single turn carries the whole prompt and reply, read from the
	// record now; the list carries neither.
	prompt, reply, found, err := a.cfg.Store.TurnText(v.Session, v.ID)
	if err != nil {
		a.internal(w)
		return Turn{}, false, err
	}
	if found {
		v.Prompt, v.Reply = prompt, reply
	}
	if v.Output, err = a.cfg.Store.TurnOutput(v.Session, v.ID); err != nil {
		a.internal(w)
		return Turn{}, false, err
	}
	if v.Replies, err = a.cfg.Store.TurnAnswers(v.Session, v.ID); err != nil {
		a.internal(w)
		return Turn{}, false, err
	}
	return v, true, nil
}

// findTurn finds turn id, as its session query picks it: rec is the record's
// turn, nil for a turn that has not started (queued, or ended before it
// started), and j the job this service runs it by, nil when it has none. One
// of the two is set when ok is true. GET /api/v0/turns/{id} and every route
// under it find a turn here, so a turn one of them answers the others know.
// It has answered when ok is false.
func (a *API) findTurn(w http.ResponseWriter, r *http.Request, id string) (rec *store.Turn, j *queue.Job, ok bool) {
	tq := store.TurnQuery{Turn: id, Limit: 1}
	if q := r.URL.Query(); q.Has("session") {
		tq.Session = q.Get("session")
		if !sessionID.MatchString(tq.Session) {
			writeError(w, http.StatusBadRequest, "session must match "+sessionID.String())
			return nil, nil, false
		}
	}
	// The job first, then the record: a turn that starts between the two
	// reads is then in the record, never taken for one that did not start.
	if a.cfg.Queue != nil {
		got, err := a.cfg.Queue.JobByTurn(queue.DefaultTeam, id)
		switch {
		case err == nil:
			if tq.Session == "" || turnSession(got) == tq.Session {
				j = &got
			}
		case !errors.Is(err, queue.ErrNotFound):
			a.internal(w)
			return nil, nil, false
		}
	}
	list, err := a.cfg.Store.Turns(tq)
	if err != nil {
		a.internal(w)
		return nil, nil, false
	}
	if len(list.Turns) > 0 {
		if j != nil && turnSession(*j) != list.Turns[0].Session {
			j = nil
		}
		return &list.Turns[0], j, true
	}
	// A message offered as a note is no turn until it runs (queue.Job.Hidden).
	if j != nil && !j.Hidden() {
		return nil, j, true
	}
	writeError(w, http.StatusNotFound, noTurn)
	return nil, nil, false
}

// sessionOfTurn is the session of turn id that a request picks: the session
// query when sent, else the turn's newest. "" when there is no such turn.
func (a *API) sessionOfTurn(id, session string) (string, error) {
	if session != "" {
		return session, nil
	}
	list, err := a.cfg.Store.Turns(store.TurnQuery{Turn: id, Limit: 1})
	if err != nil {
		return "", err
	}
	if len(list.Turns) > 0 {
		return list.Turns[0].Session, nil
	}
	if a.cfg.Queue == nil {
		return "", nil
	}
	j, err := a.cfg.Queue.JobByTurn(queue.DefaultTeam, id)
	if errors.Is(err, queue.ErrNotFound) {
		return "", nil
	}
	return turnSession(j), err
}

// callOfTurn serves a route on one model call of turn {id}: {call} must be one
// of the turn's calls.
func callOfTurn(h func(*API, http.ResponseWriter, *http.Request, string)) func(*API, http.ResponseWriter, *http.Request, string) {
	return func(a *API, w http.ResponseWriter, r *http.Request, turn string) {
		call := r.PathValue("call")
		// The call must be of the turn in the session the request names, or
		// the turn's newest: the session a turn token's check read.
		session, err := a.sessionOfTurn(turn, r.URL.Query().Get("session"))
		if err != nil {
			a.internal(w)
			return
		}
		in, err := a.cfg.Store.InTurn(call, session, turn)
		if err != nil {
			a.internal(w)
			return
		}
		if !in {
			writeError(w, http.StatusNotFound, "this turn has no such call; GET /api/v0/turns/{id}/calls lists them")
			return
		}
		h(a, w, r, call)
	}
}

// OneSession is the answer to GET /api/v0/sessions/<id>. Its detail, the copy,
// is inside the session, as a turn's detail is inside the turn.
type OneSession struct {
	Store   string  `json:"store" doc:"The store id. Send it back as store."`
	Seq     int64   `json:"seq" doc:"The seq the session was computed at."`
	Session Session `json:"session"`
}

// SessionCopy is where a session's turns run: for debugging, and to know
// whether its copy is still there.
type SessionCopy struct {
	Runner  string     `json:"runner" doc:"The machine that holds it, by its id (con_ and 16 hex digits), as GET /api/v0/runners names it. Empty for a copy made by a runner that never named its machine."`
	Kind    string     `json:"kind" doc:"copy: an isolated copy of the person's folder, removed when the session closes. worktree: a git worktree an older version made (the method retired in 0.6.12): its changes can be applied and it can be closed, but it takes no more turns. folder: the person's folder as it is, never removed."`
	Name    string     `json:"name,omitempty" doc:"The copy's folder name on its runner, under the runner's data folder: sessions/<name>. Absent for kind folder."`
	Folder  string     `json:"folder_ref,omitempty" doc:"For kind folder: the person's folder, used as it is, by its reference."`
	Closed  *time.Time `json:"closed,omitempty" doc:"When the session was closed. It takes no more turns."`
	Removed *time.Time `json:"removed,omitempty" doc:"When its runner removed the copy."`
	Error   string     `json:"error,omitempty" doc:"Why the runner could not remove the copy."`
}

// GET /api/v0/sessions/<id>
func (a *API) getSession(w http.ResponseWriter, _ *http.Request, id string) {
	// The one door: resolve the session to its workspace and answer 404 for an id
	// the record knows no session by, so a workspace id cannot masquerade as a
	// session and be shown with its copy.
	ws, ok := a.requireSession(w, id)
	if !ok {
		return
	}
	snap, err := a.cfg.Store.Snapshot()
	if err != nil {
		a.internal(w)
		return
	}
	out := OneSession{Store: snap.Store, Seq: snap.Seq}
	// A known session the snapshot lists carries its archived view; one known
	// only through its turns (no session.created row) is shown by its id and its
	// resolved workspace, so its closed state still reads.
	rec := store.Session{ID: id, Workspace: string(ws)}
	for _, s := range snap.Sessions {
		if s.ID == id {
			rec = s
			break
		}
	}
	closed := map[ids.WorkspaceID]time.Time{}
	var cp *SessionCopy
	if a.cfg.Queue != nil {
		// The copy is the workspace's, so a session with no turn of its own still
		// shows its workspace's copy.
		wsp, ok, err := a.cfg.Queue.Workspace(queue.DefaultTeam, ws)
		if err != nil {
			a.internal(w)
			return
		}
		if ok {
			// The copy belongs to its machine (queue/machines.go).
			cp = &SessionCopy{Runner: wsp.Machine, Kind: wsp.Kind, Name: wsp.Space, Folder: wsp.FolderRef,
				Closed: wsp.Closed, Removed: wsp.Removed, Error: wsp.RemovalError}
			if wsp.Closed != nil {
				closed[ws] = *wsp.Closed
			}
		}
	}
	// Archived comes from rec (the store snapshot's session.archived); closed
	// is annotated from the queue.
	out.Session = a.withClosed(rec, closed)
	out.Session.Copy = cp
	states, err := a.sessionStates([]store.Session{rec})
	if err != nil {
		a.internal(w)
		return
	}
	out.Session.State = states[id]
	writeJSON(w, http.StatusOK, out)
}

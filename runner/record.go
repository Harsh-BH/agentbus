package runner

// A runner's turn in control's record, while it runs (Config.Forward): the
// turn's events from the runner's own record, and its model calls with their
// pieces and replies, so a cockpit on control shows the turn live, and an
// agent's request tree is known to control when the agent asks another. The
// same is sent once more when the turn ends; what control holds already is
// not stored twice. What control has not taken stays in the runner's own
// store, and the outbox (outbox.go) sends it later: after the turn ended, or
// from the next runner of the machine.
//
// Who records a call is the gateway that sends it to the vendor
// (jobs/own.go). A turn on its tool's own login (queue.Attempt.OwnLogin, as
// control's start pinned it) sent its calls to the vendor from this runner's
// gateway, which recorded them: the runner sends all of them, their plan
// readings and its agent's probes (no turn, the run named as run) too, with
// the turn. Of any other turn, a runner that holds
// no secret (Config.NoSecrets) sends none of its model calls: each went
// through control's relay, which recorded it from its own copy
// (jobs/relay.go). It sends what only it sees: the turn's own events, and of
// a call's events only those its gateway made itself (relayOnly). A call that
// never reached control reached no vendor: it stays in the runner's own
// record and log.

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// relayOnly are the kinds of a call's events (those with an exchange) that
// the runner's gateway makes and control's relay cannot: own replay's refusal
// and its history steps (history.shortened, history.compacted), the notes it
// added (context.added) or held back (note.held), the guard's, and a call the runner's gateway refused on its own, before it
// reached control's relay (refuseCall, for an unrecorded path or a bad header:
// no credential is added and the call is sent nowhere, so the relay never sees
// it). Every other event of a relayed call control records itself.
var relayOnly = map[event.Kind]bool{event.ReplayFailed: true, event.HistoryShortened: true, event.HistoryCompacted: true, event.NoteHeld: true, event.ToolRefused: true,
	event.ApprovalRequested: true, event.ApprovalDecided: true, event.CallRefused: true,
	// A note own replay added to the call (replay/notes.go): control's
	// relay sees the call with it, but only this gateway knows it was a note.
	event.ContextAdded: true}

// relayedCall is true for a call's event that control's relay records itself, so
// a runner that holds no secret leaves it out of what it writes to control's
// record: it carries an exchange and is not one of the few only a gateway makes
// (relayOnly). Every runner forwards by it (forward, below), agentbus up's
// built-in one too, a process of its own since 0.6.7.
func relayedCall(kind event.Kind, hasExchange bool) bool {
	return hasExchange && !relayOnly[kind]
}

// LiveEvery is how often a running turn's new record goes to control, at
// most.
const LiveEvery = 300 * time.Millisecond

// sent is what of an attempt's record control holds.
type sent struct {
	after int64 // the runner's seq of the last event sent
	// owed are the calls of a turn on its tool's own login whose bodies
	// control does not hold yet, by exchange (bodies.go).
	owed map[string]owe
	// held are the pieces control said it holds: a call or reply naming
	// only these can go. next is, for a piece being sent, the part to send
	// next; refused are pieces control will never hold. None is kept on
	// disk: a runner that starts next asks again, and control's answer to
	// its first part says where each piece stands (bodies.go).
	held    map[string]bool
	next    map[string]int
	refused map[string]bool
	// naming is, for each body of the batch in flight ("call x", "reply
	// x"), the pieces it names: one control lacks keeps the body owed.
	naming map[string][]string
}

// live sends the turn's record as it grows, until done closes.
func (at *attempt) live(ctx context.Context, done <-chan struct{}) {
	if !at.r.cfg.Forward || at.r.cfg.Store == nil {
		return
	}
	ch, cancel := at.r.cfg.Store.Notify()
	defer cancel()
	// What the turn's start wrote goes at once: it was written before this
	// listened.
	at.forward(ctx, at.session, false)
	for {
		select {
		case <-done:
			return
		case <-ch:
		}
		at.forward(ctx, at.session, false)
		select {
		case <-done:
			return
		case <-time.After(LiveEvery):
		}
	}
}

// forward sends what control lacks of the turn's events in session, and says
// whether control holds them all now (true when nothing is forwarded: the
// runner writes control's own record), and whether control answered every
// batch it was sent: taken, or refused, which control decided. It sends a batch at
// a time, from the runner's own record. A batch that cannot be sent waits for
// the next time; at the end (final) each is tried while the attempt is live,
// as the finish is (untilAnswered), so a turn that ended while control was
// away is whole in its record once it is back. A runner
// holds no secret, so each of its model calls went through control's relay,
// which recorded the call from its own copy; the runner sends only the events
// the relay cannot (relayedCall), never the calls themselves.
func (at *attempt) forward(ctx context.Context, session string, final bool) (took, answered bool) {
	if !at.r.cfg.Forward || at.r.cfg.Store == nil || session == "" {
		return true, true
	}
	at.fwdMu.Lock()
	defer at.fwdMu.Unlock()
	s := &at.sent
	// The run's own events, and its probes' (no turn, run set): every
	// call the run's agent made, as its gateway recorded it.
	filter := store.Filter{Turn: at.job.Turn, TurnSession: session, Run: true}
	for range 10000 {
		if !final && ctx.Err() != nil {
			// The runner stops or retires: what is not sent stays for the
			// outbox (outbox.go). A post under way is not cut (post). A
			// final forward goes on: the finish waits on it (deliver), and
			// ctx is the runner's, which a shutdown ends (Codex
			// t_0348f68d5c0c5b80).
			return false, false
		}
		recs, more, err := at.r.cfg.Store.Page(s.after, filter, jobs.MaxBatch, MaxRecordBatch)
		if err != nil {
			return false, true // the runner's own record: nothing to ask control
		}
		if len(recs) == 0 {
			break
		}
		b := jobs.RecordBatch{Number: at.a.Number}
		size, last, taken := 0, s.after, 0
		for _, rec := range recs {
			if at.r.cfg.NoSecrets && !at.isOwnLogin() && relayedCall(rec.Kind, hasExchange(rec.Data)) {
				// The relay recorded it.
				last, taken = rec.Seq, taken+1
				continue
			}
			if len(rec.Data) > MaxRecordBatch {
				// Bigger than a batch may be (a tool's whole output): left
				// out, so the rest of the turn still goes.
				at.r.cfg.Logf("job %s: an event of the turn is too big to send, left out", at.job.ID)
				last, taken = rec.Seq, taken+1
				continue
			}
			if size+len(rec.Data) > MaxRecordBatch {
				break
			}
			b.Events = append(b.Events, rec.Data)
			size += len(rec.Data)
			last, taken = rec.Seq, taken+1
		}
		// The bodies of the turn's calls go with its events, as far as the
		// batch has room (bodies.go).
		at.owe(recs[:taken])
		size = at.attach(&b, size)
		var ack jobs.RecordAck
		if len(b.Events) > 0 || len(b.Parts)+len(b.Bodies) > 0 {
			if took, answered, fived := at.send(ctx, "record", b, &ack, final); !took {
				at.r.cfg.Logf("job %s: the turn's record could not be sent", at.job.ID)
				at.mu.Lock()
				if answered {
					// Control's answer, not a failure to reach it: the
					// outbox lets the attempt go on it (outbox.go).
					at.refused = true
				} else if fived {
					// Control is there and failing: the outbox counts
					// these and gives up after recordTries (outbox.go).
					at.fived = true
				}
				at.mu.Unlock()
				return false, answered
			}
		}
		s.after = last
		at.bodiesTaken(b, ack)
		// Control holds the record up to here: the outbox's cursor moves,
		// and a count of 5xx answers starts again.
		at.mu.Lock()
		at.fives = 0
		at.mu.Unlock()
		at.r.saveOutbox(at, session, last)
		if !more && taken == len(recs) {
			break
		}
	}
	// What bodies are still owed and kept now go on their own: a body is
	// kept after its call's events are (gateway/bodies.go).
	return at.sendBodies(ctx, session, final)
}

// hasExchange says whether an event's data names a model call's exchange.
func hasExchange(data []byte) bool {
	var e struct {
		Exchange string `json:"exchange"`
	}
	return json.Unmarshal(data, &e) == nil && e.Exchange != ""
}

// send posts body to the attempt's op: once, or when final until control
// answers while the attempt is control's (untilAnswered). It says whether
// control took it, whether control answered at all: a refusal is an
// answer (control decided), no answer is not; and whether its last answer
// was control's own 5xx (await.go), the one answer that may give a record
// up.
//
// Such an answer is tried recordTries times, then counted as an answer: the
// record is given up, the finish goes, and control closes the run whose end
// it did not get (jobs.closeOpenRuns). That is Buildkite's rule for a job's
// log chunks (agent/run_job.go: failed chunks are counted, the finish is not
// held for them). Only no answer at all (control away, as in a restart, or a
// proxy's 502 for it) is waited out like the finish.
// recordTries is how many such answers in a row a call takes before it is
// given up: a final record batch (send), a wait for control (awaitControl).
const recordTries = 3

func (at *attempt) send(ctx context.Context, op string, body, out any, final bool) (took, answered, fived bool) {
	fives := 0
	try := func() bool {
		var e controlError
		status, err := at.post(ctx, op, body, out, &e)
		// The runner's one rule (await.go), with one more for a record:
		// only control's own answer may give it up. Control's own 5xx
		// (unusable with no error from the call) counts towards
		// recordTries. A reply that cannot be read is unusable to a turn's
		// wait, but it may be a proxy's or one cut on the way, never
		// control's word, so it counts nothing here and the batch is sent
		// again, as no answer from control (a proxy's 502 too) is.
		v := verdictOf(status, err, &e)
		took = v == heard && status == http.StatusOK
		answered = v == heard
		fived = v == unusable && err == nil
		if fived {
			if fives++; fives >= recordTries {
				answered = true
			}
		}
		at.mu.Lock()
		at.heard = v
		at.mu.Unlock()
		return answered
	}
	if final {
		untilAnswered(ctx, at.r.cfg.Retire, at.gone, try)
	} else {
		try()
	}
	return took, answered, fived
}

// sessionOf is the turn's session at its end: the result's, or the one it
// started in.
func (at *attempt) sessionOf(f queue.Finish) string {
	if res, _ := queue.ReadResult(f.Result); res.Session != "" {
		return res.Session
	}
	return at.session
}

// isOwnLogin says the attempt's turn runs on its tool's own login, so its
// calls are this runner's to send (queue.Attempt.OwnLogin, pinned by
// control's start).
func (at *attempt) isOwnLogin() bool {
	at.mu.Lock()
	defer at.mu.Unlock()
	return at.a.OwnLogin
}

package runner

// What a runner does when a call of an attempt's to control gets no answer it
// can use: the one rule its setup's reads of control's record (History.read)
// and its sends of a session's earlier turns (flushSession, send) follow.
//
//   - Control did not answer (verdictOf: noAnswer): no connection, no reply in
//     time, or a 5xx that is not control's own. The call is tried again, a
//     second apart at first and up to FinishRetry, as the take loops and a
//     turn's end are, for as long as the wait lasts.
//   - A reply that will not get better (unusable): a reply cut short, not read
//     in time, or not the JSON asked for (one over the read's limit is cut),
//     or control's own 5xx. Tried recordTries times in a row, then the wait
//     ends with it, and the caller fails with its own reason. A call control
//     did not answer between two of them starts the count again: control went
//     away, and its next reply is a new one.
//   - A record is stricter: only control's own answer may give it up. A reply
//     that cannot be read ends a turn's wait, but counts nothing towards
//     giving a record up (send), and only the outbox's own drain counts at
//     all: a wait on behalf of one turn never decides that another turn's
//     record is given up (drainOne, own).
//   - What ends the wait (awaitEnd): an answer; the attempt no longer
//     control's (stale); the person's stop (cancel); the runner stopping
//     (its context). A runner that retires (Config.Retire) takes no new job,
//     but the jobs it holds are its to finish: a retire does not end the wait.
//
// Control marks every reply of the runner protocol as its own
// (jobs.ReplyHeader). A proxy in front of control, which answers 502, 503 or
// 504 while control restarts, does not, while it passes control's own
// replies on with the mark. So a 5xx with the mark is control's answer, and
// any other 5xx is no answer from control. A control before 0.7.2 marks
// nothing, so each of its 5xx is waited out as a restart is; a release
// runner refuses such a control at its start (refuseControl), so only a
// source build meets one.

import (
	"context"
	"errors"
	"time"

	"github.com/staysup/agentbus/jobs"
)

// verdict is one call to control, as a wait for control reads it.
type verdict int

const (
	// heard: control answered, with a reply the caller can read (a
	// refusal is an answer too).
	heard verdict = iota
	// noAnswer: control did not answer.
	noAnswer
	// unusable: a reply that will not get better by asking again soon.
	unusable
)

// controlError is the error body of a call to control, and whether control
// itself sent the reply (jobs.ReplyHeader), as callLimit reads it.
type controlError struct {
	jobs.JobError
	control bool
}

// verdictOf reads one call: its status, the error callLimit gave, and the
// error body it decoded (nil when the call decoded none).
func verdictOf(status int, err error, body *controlError) verdict {
	switch {
	case errors.Is(err, errReplyUnread), errors.Is(err, errReplyTimedOut), errors.Is(err, errReplyNotJSON):
		return unusable
	case err != nil:
		return noAnswer
	case status >= 500 && (body == nil || !body.control):
		return noAnswer // a proxy's answer, not control's
	case status >= 500:
		return unusable
	}
	return heard
}

// awaitEnd is how a wait for control ended.
type awaitEnd int

const (
	awaitHeard     awaitEnd = iota // control answered
	awaitUnusable                  // recordTries unusable replies in a row
	awaitStale                     // control said the attempt is not current
	awaitCancelled                 // the person stopped the job
	awaitStopping                  // the runner stops
)

// awaitControl calls try until control answers, as the rule above says, and
// says how the wait ended. try is handed a context that ends with the wait:
// a read under way when the person stops the job is given up at once
// (History.read). A record batch under way is not: at.post sends it to its
// end, so a flush's wait ends once that batch is answered or the client's
// limit runs out, and the stop takes effect then.
func (at *attempt) awaitControl(ctx context.Context, try func(context.Context) verdict) awaitEnd {
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-at.cancel:
		case <-at.stale:
		case <-call.Done():
		}
		cancel()
	}()
	wait, bad := time.Second, 0
	for {
		switch try(call) {
		case heard:
			return awaitHeard
		case unusable:
			if bad++; bad >= recordTries {
				return awaitUnusable
			}
		default:
			bad = 0
		}
		if end, over := at.awaitOver(ctx); over {
			return end
		}
		select {
		case <-at.r.after(wait):
		case <-at.cancel:
		case <-at.stale:
		case <-ctx.Done():
		}
		if end, over := at.awaitOver(ctx); over {
			return end
		}
		wait = min(2*wait, FinishRetry)
	}
}

// awaitOver says whether a wait for control is over without an answer, and
// why.
func (at *attempt) awaitOver(ctx context.Context) (awaitEnd, bool) {
	switch {
	case at.gone():
		return awaitStale, true
	case isClosed(at.cancel):
		return awaitCancelled, true
	case ctx.Err() != nil:
		return awaitStopping, true
	}
	return 0, false
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// after is the runner's clock for the waits between tries (awaitControl): a
// test hands its own (Runner.clock), else the machine's.
func (r *Runner) after(d time.Duration) <-chan time.Time {
	if r.clock != nil {
		return r.clock(d)
	}
	return time.After(d)
}

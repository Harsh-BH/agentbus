//go:build integration

package api

import (
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/testwait"
)

// A wait runs out by the clock the API is handed, not by the machine's: it
// holds while that clock stands still, and answers with the turn as it stands
// once it has moved on by the wait. The same through call_api, whose own
// request has a body and so a limit on sending it (300 ms here), which must not
// end the wait.
func TestTurnWaitRunsOutByTheClock(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := stillClock(e)
	runs(t, e, "s1", "t_1")
	plain := waitOn(e, token, "t_1")
	tool := make(chan map[string]any, 1)
	go func() { tool <- callAPI(t, e, token, "GET", "/api/v0/turns/t_1?wait=25", "") }()
	untilWaiting(t, e, 2)
	bodyOver := time.Now().Add(e.api.cfg.BodyTimeout)
	testwait.Past(t, "the tool call's body limit", bodyOver)
	c.ns.Add(int64(MaxTurnWait*time.Second) - 1)
	// The listener reads the clock at each write, and has acted on a reading
	// once it makes the next. Three readings may have begun before the clock
	// moved (each wait's own, and the listener's), so the fifth from here says
	// the listener acted on the new time. A wait a moment short still holds.
	from := c.reads.Load()
	testwait.Until(t, "the listener to read the clock", func() bool {
		emit(t, e.store, event.ModelRequested, "other")
		return c.reads.Load() >= from+5
	})
	if n := waiting(e); n != 2 {
		t.Fatalf("%d reads wait a moment before their time, want 2", n)
	}
	c.ns.Add(1)
	if s := testwait.Recv(t, "the wait to run out", plain).state(t); s != "working" {
		t.Errorf("the turn reads %s", s)
	}
	if v := testwait.Recv(t, "the tool call's wait to run out", tool); dig(v, "result", "isError") == true || !strings.Contains(resultText(v), `"state":"working"`) {
		t.Errorf("call_api answered %v", v)
	}
}

//go:build integration

package runner

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/staysup/agentbus/harness"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/testwait"
)

// awayTransport fails every call while away is set, as a stopped control
// does (no connection), and counts the takes it failed. Back, it hands the
// rest to next, but answers takes itself as a control with no job does: at
// once for a take that waits for none, and only when the caller gives up for
// one that waits, so a runner that long-polls first hears control is back
// a long poll later.
type awayTransport struct {
	away      atomic.Bool
	takesLost atomic.Int32
	next      http.RoundTripper
}

var errAway = errors.New("control is away")

func (a *awayTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if a.away.Load() {
		if strings.HasSuffix(r.URL.Path, "/api/v0/runner/take") {
			a.takesLost.Add(1)
		}
		return nil, errAway
	}
	if strings.HasSuffix(r.URL.Path, "/api/v0/runner/take") {
		var b jobs.TakeRequest
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&b)
		}
		if b.WaitMS > 0 {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{},
			Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
	}
	return a.next.RoundTrip(r)
}

// A report that changed (here a tool that appeared, as a login that ran out
// would) and met a stopped control goes again as soon as control answers a
// take, not at the next probe an interval later, and the first take after
// one that failed waits for no job, so that answer comes at once. (Before
// 0.7.2 the report waited for the next beat of a probe loop: a minute, or
// here, with no probe loop running, for ever.)
func TestAChangedReportGoesWhenControlAnswersAgain(t *testing.T) {
	cfg, q, rn := restartWorld(t)
	tr := &awayTransport{next: http.DefaultTransport}
	cfg.HTTP = &http.Client{Transport: tr}
	r, err := Enroll(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The probe found a tool, and its report meets a stopped control.
	tr.away.Store(true)
	r.probeMu.Lock()
	r.probed = []harness.Report{{Name: "claude", Installed: true, Version: "9.9.9", Login: harness.LoginNo}}
	r.probes++
	r.probeMu.Unlock()
	if ok, _ := r.beat(ctx); ok {
		t.Fatal("control took the report while it was away")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.loop(ctx, queue.LaneInteractive, func(queue.Job, queue.Attempt) {})
	}()
	testwait.Until(t, "a take fails while control is away", func() bool { return tr.takesLost.Load() > 0 })
	tr.away.Store(false)

	testwait.Until(t, "control holds the changed report", func() bool {
		got, err := q.GetRunner(queue.DefaultTeam, rn.ID)
		if err != nil || got.Caps == nil {
			return false
		}
		for _, h := range got.Caps.CLIs {
			if h.Name == "claude" && h.Version == "9.9.9" {
				return true
			}
		}
		return false
	})
	cancel()
	testwait.Recv2(t, "the take loop to stop", done)
}

// heldBeatTransport hands calls to next, but fails the first take, answers
// the second with a job, holds every later one until the caller gives up,
// and holds every runner heartbeat until release closes, once held is set.
type heldBeatTransport struct {
	held    atomic.Bool
	takes   atomic.Int32
	release chan struct{}
	next    http.RoundTripper
}

func (h *heldBeatTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	switch {
	case h.held.Load() && strings.HasSuffix(r.URL.Path, "/api/v0/runner/heartbeat"):
		select {
		case <-h.release:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	case h.held.Load() && strings.HasSuffix(r.URL.Path, "/api/v0/runner/take"):
		switch h.takes.Add(1) {
		case 1:
			return nil, errAway
		case 2:
			b, _ := json.Marshal(jobs.TakenWork{Job: &queue.Job{ID: "job_1", Kind: queue.KindTurn},
				Attempt: &queue.Attempt{ID: "att_1", Number: 1}})
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
				Body: io.NopCloser(strings.NewReader(string(b))), Request: r}, nil
		}
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return h.next.RoundTrip(r)
}

// The report sent as control answers again never holds up the job the same
// take returned: the job starts while the beat still waits on control. (Fable
// 2026-12-23: the beat ran before the job, so a slow heartbeat held its start
// past its lease.)
func TestTheReportAfterControlIsBackHoldsNoJob(t *testing.T) {
	cfg, _, _ := restartWorld(t)
	tr := &heldBeatTransport{release: make(chan struct{}), next: http.DefaultTransport}
	cfg.HTTP = &http.Client{Transport: tr}
	r, err := Enroll(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// A report is owed: the probe found a tool control has not heard of.
	r.probeMu.Lock()
	r.probed = []harness.Report{{Name: "claude", Installed: true, Version: "9.9.9", Login: harness.LoginNo}}
	r.probes++
	r.probeMu.Unlock()
	tr.held.Store(true)
	started := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.loop(ctx, queue.LaneInteractive, func(queue.Job, queue.Attempt) { started <- struct{}{} })
	}()
	testwait.Recv(t, "the job to start while the report waits on control", started)
	close(tr.release)
	cancel()
	testwait.Recv2(t, "the take loop to stop", done)
}

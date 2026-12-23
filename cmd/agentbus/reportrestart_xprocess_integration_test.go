//go:build integration

package main

// A runner's report reaches control as soon as control is back, across
// processes: control and a runner of their own, control stopped by a file
// the runner's probe waits on.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Control stops while a new runner's first probe runs, so the probe's report
// (its tools, the first report that names them) meets a stopped control.
// Once control is back the report goes on the take loops' wait, not at the
// next probe, and a turn is routed to the runner. The probe interval is an
// hour here: before 0.7.2 nothing sent the report until the next probe (a
// minute in a real run), so this waited until the binary's -timeout.
func TestXProcControlStopsBeforeARunnersFirstReport(t *testing.T) {
	t.Parallel() // its own control, runner and data folders
	folder := t.TempDir()
	scratch := t.TempDir()
	asked, answer, hold := filepath.Join(scratch, "asked"), filepath.Join(scratch, "answer"), filepath.Join(scratch, "beat")
	x := startServerEnv(t, []string{"AGENTBUS_TEST_PROBE_MS=3600000"}, "claude")
	// The probe's status command waits for answer once it is asked, and the
	// probe's beat for hold once its rows are the runner's own.
	x.setAgentEnv("ABTEST_FAKE_AUTH_EXIT=0", "ABTEST_FAKE_STATUS_ASKED="+asked, "ABTEST_FAKE_STATUS_WAIT="+answer,
		"AGENTBUS_TEST_PROBE_HOLD="+hold, "ABTEST_FAKE_STDOUT=done")
	x.addRunner("new", folder)
	waitFor(t, "the runner's first probe runs", func() bool { _, err := os.Stat(asked); return err == nil })
	x.whileStopped(func() {
		// The probe ends with control away; nothing could carry its rows
		// before control stopped, since they were not the runner's yet.
		if err := os.WriteFile(answer, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the probe's rows are the runner's own", func() bool {
			return strings.Contains(x.runnerLogOf("new"), "test.probe_hold")
		})
		if err := os.WriteFile(hold, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the probe's report fails with control away", func() bool {
			log := x.runnerLogOf("new")
			i := strings.Index(log, "test.probe_hold")
			return i >= 0 && strings.Contains(log[i:], "runner.report_failed")
		})
	})
	waitFor(t, "the runner's first report on control", func() bool {
		r, ok := x.runnerNamed("new")
		return ok && len(r.Harnesses) > 0
	})
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref, "machine": fs[0].Machine,
		"prompt": "hello", "isolate": true})
	if code/100 != 2 || st.Turn == "" {
		t.Fatalf("start: %d %+v", code, st)
	}
	if state, why := waitEndedState(t, x, st.Turn); state != "completed" {
		t.Fatalf("the turn ended %s (%s), want finished", state, why)
	}
}

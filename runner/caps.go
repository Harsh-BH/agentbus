package runner

// What this runner reports of itself (queue.Capabilities): its machine, its
// isolation backends, its CLIs as its own probe finds them, its inventory,
// and its machine's id with the folders it holds.
//
// The beat and the report (protocol 9, queue/report.go). The probe loop runs
// at start, every interval control gave (probe_ms), after a turn that ended
// failed, and when a reply asks; it beats after each probe. The beat names
// the report's generation, and carries the whole report only when it
// changed (the generation goes up by 1), when control asks for it, or once
// queue.ReportEvery intervals have passed. Only the probe loop sends a beat
// with nothing new: a stuck probe sends none, so control reads its report
// stale. The wall loop and a folder job send the report when they changed
// it, so a Copy turn and a typed folder wait for no probe.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/staysup/agentbus/harness"
	"github.com/staysup/agentbus/isolation"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/proctag"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/wall"
)

// caps is what the runner can report now. harnesses is nil before a probe,
// and walled before a wall probe.
func (r *Runner) caps(harnesses []harness.Report, walled *wall.Result) *queue.Capabilities {
	// What each harness's own models cache held at its latest read: after a
	// turn, or in this machine's home on a probe (run.Engine.ReadOwnModels).
	if seen := r.cfg.Engine.Models(); len(seen) > 0 {
		harnesses = slices.Clone(harnesses)
		for i, h := range harnesses {
			// A cache left by a tool no longer installed offers nothing.
			if m, ok := seen[h.Name]; ok && h.Installed {
				at := m.At
				harnesses[i].Models, harnesses[i].ModelsAt = m.Names, &at
			}
		}
	}
	c := &queue.Capabilities{OS: runtime.GOOS, Arch: runtime.GOARCH, CLIs: harnesses, Inventory: MachineInventory()}
	if r.cfg.Workdir != "" {
		// How this machine makes copies, worked out here (DESIGN_0_6_11
		// 3.1b): control reads it and decides nothing of it.
		why := isolation.OverlayHere(r.cfg.Workdir)
		c.Copies = &queue.CopiesReport{Overlay: why == "", OverlayWhy: why}
	}
	// The last walk of the runner's folder, only to a control that reads it:
	// one of protocol 15 refuses a report with a key it does not know.
	r.probeMu.Lock()
	storage := r.storage
	r.probeMu.Unlock()
	if storage != nil && r.ctlProto.Load() >= 16 {
		c.Storage = storage
	}
	// Each agent home's own login, only to a control that reads it: one of
	// protocol 17 or below refuses a report with a key it does not know.
	r.probeMu.Lock()
	logins := r.homeLogins
	r.probeMu.Unlock()
	if len(logins) > 0 && r.ctlProto.Load() >= 18 {
		c.Logins = logins
	}
	if walled != nil {
		c.Wall = &queue.WallReport{Engine: wall.Engine, Version: walled.Version, Levels: walled.Levels, Problem: walled.Problem, NoSockets: walled.NoSockets}
	}
	if f := r.cfg.Folders; f != nil {
		// This machine, and the folders the runner holds on it.
		c.Machine = f.Machine()
		// Each folder is looked at first: one no longer there is reported
		// missing, and forgotten once missing long enough (folders.Tidy).
		if err := f.Tidy(); err != nil {
			r.cfg.Logf("folders.tidy: %v", err)
		}
		for _, fo := range f.List(queue.MaxFolders) {
			used := fo.Used
			info := queue.FolderInfo{Ref: fo.Ref, Name: fo.Name, Used: &used, Missing: fo.Missing}
			// The method a new copy of it gets here, as auto picks it.
			if p, ok := f.Path(fo.Ref); ok && r.cfg.Workdir != "" && !fo.Missing {
				plan := isolation.PlanFor(p, r.cfg.Workdir)
				info.Method, info.Fallback = plan.Method, plan.Fallback
			}
			c.Folders = append(c.Folders, info)
		}
	}
	return c
}

// MinTurnsAtOnce and MaxDefaultTurnsAtOnce bound a machine's default turns
// at once.
const (
	MinTurnsAtOnce        = 2
	MaxDefaultTurnsAtOnce = 8
)

// DefaultTurnsAtOnce is this machine's turns at once when nobody set one on
// its row: half its logical CPUs, at least MinTurnsAtOnce and at most
// MaxDefaultTurnsAtOnce. The runner works it out and reports it
// (DESIGN_0_6_11 3.0); control only reads it.
//
// An agent process mostly waits on its model (about 60 MB each, measured on
// a 10-core Mac, 2026-11-26), so the CPU count is a cautious stand-in for
// what a machine can carry, not a measure of it.
func DefaultTurnsAtOnce(cpus int) int {
	return min(max(cpus/2, MinTurnsAtOnce), MaxDefaultTurnsAtOnce)
}

// MachineInventory is what this machine runs at once by default: its turns
// at once (DefaultTurnsAtOnce), its folder jobs, and its CPUs. The runner
// reports it, and agentbus login sends it before the machine's first report.
func MachineInventory() *queue.Inventory {
	n := runtime.NumCPU()
	return &queue.Inventory{Turns: queue.Class{Total: DefaultTurnsAtOnce(n)}, FolderJobs: queue.Class{Total: queue.FolderCapacity}, CPUs: n}
}

// report probes the harnesses and beats, now and every interval, until ctx
// ends. Without LookPath it finds no harness; Take still hands it a job on a
// harness no runner has, whose engine then refuses it with how to install
// the program.
//
// The wall is probed beside the harnesses, on a loop of its own, and each
// result that changed the report is sent as it ends. A Copy turn waits for
// the first wall probe (no runner takes it before one is reported), so
// neither probe waits for the other: run one after the other, a Copy turn
// after a runner started waited for every harness's status command too
// (found 2026-11-30: two cross-process tests timed out under -race).
func (r *Runner) report(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	if r.cfg.Wall != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.every(ctx, nil, func() {
				w := r.cfg.Wall(ctx)
				if ctx.Err() != nil {
					return
				}
				r.probeMu.Lock()
				r.walled = &w
				r.probeMu.Unlock()
				r.beat(ctx)
			})
		}()
	}
	// Agents' homes, on a loop of their own (homelogins.go).
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.homesLoop(ctx)
	}()
	r.every(ctx, r.kick, func() {
		hs := probeHarnesses(ctx, r.cfg.LookPath, r.cfg.Environ, probeGrace, r.cfg.Logf)
		if ctx.Err() != nil {
			return
		}
		// Each tool's own models cache in this machine's home, so its list
		// goes with this report, the first one included, and not only
		// after the tool's first turn here.
		env := os.Environ()
		if r.cfg.Environ != nil {
			env = r.cfg.Environ()
		}
		r.cfg.Engine.ReadOwnModels(env)
		r.plansRead = stampPlans(hs, r.plansRead, time.Now())
		r.probeMu.Lock()
		r.probed = hs
		r.probes++
		r.probeMu.Unlock()
		if r.cfg.ProbeHold != "" {
			r.cfg.Logf("test.probe_hold")
			holdUntil(ctx, r.cfg.ProbeHold)
		}
		// Another beat may have taken this probe to control already: this
		// one then sends only a report that changed (beat).
		r.beat(ctx)
	})
}

// probeGrace is how long what a probe's commands left running has after
// SIGTERM, before SIGKILL. A probe with its stop takes at most
// harness.ProbeWorst and proctag.StopTakes of this, which still fits in
// harness.ProbeEvery (TestProbeStopFitsTheInterval).
const probeGrace = time.Second

// probeHarnesses is harness.ProbeAll, and it leaves nothing running: every
// command it starts carries a tag of this probe's own (proctag), and what
// still carries it when the commands have ended is stopped before it
// returns. A process keeps its tag when it leaves its parent's process group,
// which a group kill would miss. The runner's stop waits for its probe
// (report), so a stopped runner leaves nothing of a probe either. Found
// 2026-12-17: agy 1.5.32's status command (agy usage --json) starts a
// background updater in a process group of its own, which wrote to
// ~/.gemini/antigravity-cli after a test's runner had stopped, while the
// test's home was being removed. environ nil is the process's own
// environment, as for ProbeAll. grace is the leftovers' time after SIGTERM
// (probeGrace); logf says what a stop could not end.
func probeHarnesses(ctx context.Context, lookPath func(string) (string, error), environ func() []string, grace time.Duration, logf func(string, ...any)) []harness.Report {
	tag := probeTag()
	defer stopProbe(tag, grace, logf)
	return harness.ProbeAll(ctx, lookPath, func() []string {
		base := os.Environ()
		if environ != nil {
			base = environ()
		}
		return probeEnv(base, tag)
	})
}

// probeTag is a new probe's own tag: random, so two runners in one process
// (a test's) or on one machine never stop each other's commands.
func probeTag() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "probe_" + hex.EncodeToString(b)
}

// probeEnv is base with tag as its turn tag in place of any it carried, and
// the turn tag it carried kept as one it runs inside (proctag.Nested). A
// workspace tag it carried stays. So a runner inside a turn has its probes'
// leftovers stopped by that turn's end, and its copy's close, too. The
// process sweep asks control about the tag as about a turn, which control
// never names as ended, so the sweep leaves a probe to stop its own.
func probeEnv(base []string, tag string) []string {
	out := make([]string, 0, len(base)+2)
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if k != proctag.Turn && k != proctag.Within {
			out = append(out, kv)
		}
	}
	return append(append(out, proctag.Env(tag, "")...), proctag.Nested(base)...)
}

// stopProbe stops every process that carries tag, and what those start
// while they stop (proctag.Stop). What still runs when the stop gives up
// (stuck in the kernel, where SIGKILL waits) is said in the log, never left
// unsaid.
func stopProbe(tag string, grace time.Duration, logf func(string, ...any)) {
	st := proctag.Stop(func(p proctag.Proc) bool { return p.Turn == tag }, grace)
	if st.Left > 0 {
		logf("runner.probe_left stopped=%d left=%d", st.Signalled, st.Left)
	}
}

// stampPlans sets the ReadAt of each plan reading in hs, in place: the one
// it had in last when the reading is the same and that ReadAt is less than
// harness.PlanRefresh old, else now. So the report changes only when a
// reading does, or once per PlanRefresh, and control records each ReadAt
// once (jobs.recordPlans). It returns the readings stamped, by planKey, for
// the next probe, with those of last still that fresh which this probe did
// not read: one failed read of a usage forgets nothing. The key holds the
// account, as the record does, so a reading of another account on the same
// harness never takes the ReadAt of the one before, also across a probe that
// read no plan in between. A harness whose status names no account (agy,
// codex: Account "") keys both the same, so a probe that says it is logged
// out (harness.LoginNo) forgets its readings: the next login may be another
// account. A failed or timed-out status read is harness.LoginUnknown, not
// no, and forgets nothing.
func stampPlans(hs []harness.Report, last map[planKey]harness.PlanReading, now time.Time) map[planKey]harness.PlanReading {
	out := map[string]bool{}
	for _, h := range hs {
		if h.Login == harness.LoginNo {
			out[h.Name] = true
		}
	}
	kept := map[planKey]harness.PlanReading{}
	for k, was := range last {
		if now.Sub(was.ReadAt) < harness.PlanRefresh && !out[k.Harness] {
			kept[k] = was
		}
	}
	next := maps.Clone(kept)
	for i := range hs {
		for j := range hs[i].Plan {
			p := &hs[i].Plan[j]
			k := planKey{Harness: hs[i].Name, Account: hs[i].Account, Window: p.Window}
			if was, ok := kept[k]; ok && samePlanReading(was, *p) {
				p.ReadAt = was.ReadAt
			} else {
				p.ReadAt = now.UTC()
			}
			next[k] = *p
		}
	}
	return next
}

// planKey is what a plan reading is stamped by: the harness, the account
// its status names (harness.Report.Account, "" when none) and the window.
type planKey struct {
	Harness, Account, Window string
}

// samePlanReading says a and b say the same of their window, whenever read.
func samePlanReading(a, b harness.PlanReading) bool {
	if (a.ResetsAt == nil) != (b.ResetsAt == nil) || (a.ResetsAt != nil && !a.ResetsAt.Equal(*b.ResetsAt)) {
		return false
	}
	return a.UsedPercent == b.UsedPercent && a.WindowMinutes == b.WindowMinutes
}

// every runs probe now and then once each interval control gave, counted
// from when the last probe began, and at once when kick fires (nil: never),
// until ctx ends. So the beats come one interval apart, or one probe apart
// when a probe takes longer, never a probe and an interval apart: control
// reads a report stale after queue.StaleAfter intervals with no probed beat,
// and a probe that fits in an interval (harness.ProbeWorst) never comes near
// that (found 2026-12-02: the wait was counted from the probe's end, so every
// probe's own time was added to the gap between beats).
func (r *Runner) every(ctx context.Context, kick <-chan struct{}, probe func()) {
	for {
		began := time.Now()
		probe()
		select {
		case <-ctx.Done():
			return
		case <-kick:
		case <-time.After(untilNext(began, time.Now(), r.interval())):
		}
	}
}

// untilNext is how long after a probe that began at began and ended at now
// the next one starts: the interval counts from the start, so a probe that
// took the whole interval is followed at once.
func untilNext(began, now time.Time, interval time.Duration) time.Duration {
	return interval - now.Sub(began)
}

// interval is the probe interval control gave, or harness.ProbeEvery before
// it gave one.
func (r *Runner) interval() time.Duration {
	if d := time.Duration(r.probeEvery.Load()); d > 0 {
		return d
	}
	return harness.ProbeEvery
}

// setInterval keeps the interval a reply of control's gave, in milliseconds.
func (r *Runner) setInterval(ms int64) {
	if ms > 0 {
		r.probeEvery.Store(int64(time.Duration(ms) * time.Millisecond))
	}
}

// probeNow asks the probe loop to probe at once: after a turn that ended
// failed, since that is when a login most often went away, and when
// control's reply asks. A probe already asked for is not asked twice.
func (r *Runner) probeNow() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
	select {
	case r.homeKick <- struct{}{}:
	default:
	}
}

// beat sends the runner's heartbeat now, with its last probes: after each
// probe, and from the wall loop or a folder job that registered a folder, so
// GET /api/v0/folders lists it before the job ends without waiting for a
// probe.
//
// The beat that first carries a CLI probe's rows to control is marked
// probed, whichever loop sends it, and no other is: control stamps the
// report reported on it, and reads the rows' age from such beats alone, so a
// stuck probe's rows go stale whatever else is sent (found in review
// 2026-12-02: a wall report every 5 intervals made them read fresh again).
// One owner of "this probe reached control" (probes against sentProbe, read
// under beatMu) makes a probe's rows land once: before it, the probe loop's
// beat alone was marked probed, so a wall beat that came between a probe and
// that beat sent its rows unprobed (control held rows with no reported_at,
// and recorded runner.reported), and the probe loop's beat then stamped the
// same report reported (a second runner.reported; found in review
// 2026-12-20). A beat with no probe to carry sends only a report that
// changed: one with nothing new would say the rows are fresh.
//
// One beat at a time, each read while it is sent, and each full report a
// newer generation than the last: control keeps the newest, so a folder
// that left the report (folders.List) does not come back from an older one.
// It says whether control took the beat (or there was nothing to send), and
// else the status control answered it with. The status is 0 when control did
// not answer, answered a 2xx whose body could not be read, or refused its
// generation (409) on the second send: each is a beat to send again. Any
// other status control answered stands, a 409 aside, whether or not its body
// could be read.
func (r *Runner) beat(ctx context.Context) (ok bool, status int) {
	r.beatMu.Lock()
	defer r.beatMu.Unlock()
	r.probeMu.Lock()
	hs, walled, probes, homeProbes := r.probed, r.walled, r.probes, r.homeProbes
	r.probeMu.Unlock()
	probe := probes != r.sentProbe
	// A probe of agents' homes is marked on the beat once, as a CLI probe
	// is, only to a control that reads the mark: one of 17 or below refuses a
	// key it does not know. The rows' age is that probe's, never the CLI
	// probe's.
	homesOn := r.ctlProto.Load() >= 18
	homesProbe := homesOn && homeProbes != r.sentHomeProbe
	c := r.caps(hs, walled)
	key, _ := json.Marshal(c)
	full := string(key) != r.sentKey || r.ask || time.Since(r.sentAt) >= queue.ReportEvery*r.interval()
	if !probe && !homesProbe && !full {
		return true, 0
	}
	// Every full report is a new generation, and control takes a report only
	// when it is newer than the one it holds: one number, one body, across a
	// restart too. A report control asked for is the body of the generation
	// a beat named, which control does not hold, so it keeps its number.
	if full && !r.ask {
		r.gen++
	}
	// At most twice: control may ask for the report a beat named, or refuse
	// a generation older than its own, and the second send answers either.
	for range 2 {
		b := jobs.RunnerBeat{Labels: r.cfg.Labels, Protocol: jobs.ProtocolVersion, Generation: r.gen, Probed: probe, HomesProbed: homesProbe}
		if full {
			b.Capabilities = c
		}
		var rep jobs.RunnerBeatReply
		var stale jobs.StaleReport
		status, err := callErr(ctx, r.cfg.HTTP, r.cfg.Queue+"/api/v0/runner/heartbeat", r.token, b, &rep, &stale)
		switch {
		case err == nil && status == http.StatusOK:
			r.setInterval(rep.ProbeMS)
			r.ctlProto.Store(int32(rep.Protocol))
			r.ask = false
			if full {
				r.sentKey, r.sentAt = string(key), time.Now()
			}
			if rep.Probe {
				r.probeNow()
			}
			if !rep.Report || full {
				r.sentProbe = probes
				if homesProbe {
					r.sentHomeProbe = homeProbes
				}
				return true, 0
			}
			r.ask, full = true, true
		case status == http.StatusConflict:
			// Two reports crossed, or control kept a newer one from before
			// this runner restarted: count on from control's. A 409 whose
			// body could not be read names no generation (stale stays 0), so
			// this one counts on by one, and a later send by one more, as
			// a readable 409 is sent again (review 2026-12-21: an unreadable
			// 409 stood as a refusal, and a restart did not start).
			r.gen = max(r.gen, stale.Generation) + 1
			r.ask, full = true, true
		default:
			// Sent again with the next beat: the take loop's, once control
			// answers a take again (loop), if no loop beats before.
			r.ask = full
			r.cfg.Logf("runner.report_failed status=%d", status)
			// Control's status stands whenever it answered, even with a body
			// that could not be read: a refusal is one. Only a 2xx whose body
			// could not be read reads as no answer, to be sent again. A clean
			// 2xx other than 200 (a 204) is an answer, and stands as the
			// identity check's does (runner.go, Enroll): sent again, it
			// would be answered the same way until the runner stops.
			if status/100 == 2 && err != nil {
				return false, 0
			}
			return false, status
		}
	}
	return false, 0
}

// wallReading is one reading of this runner's last wall probe, for one turn
// that must run in a wall of the level: refusal says why the runner cannot
// run it, or "" when the probe lists the level, and noSockets is then the
// shape the turn's wall is built in (wall.Result.NoSockets). The same
// reading allows the turn and names the shape, and goes with the turn to
// what builds its wall (run.Request.WallNoSockets): a second reading, taken
// when the wall was built, could come from a later probe that failed and
// name the open shape on a machine where only the closed one holds (found
// in review 2026-11-29, t_f7f7177fbdaec80a).
func (r *Runner) wallReading(level string) (refusal string, noSockets bool) {
	r.probeMu.Lock()
	w := r.walled
	r.probeMu.Unlock()
	switch {
	case w == nil:
		return "this turn must run in a " + level + " wall, and this runner has not probed for one yet; it probes when it starts", false
	case w.Problem != "":
		return "this turn must run in a " + level + " wall, and this runner cannot build one: " + w.Problem, false
	case !slices.Contains(w.Levels, level):
		return "this turn must run in a " + level + " wall, and this runner's build cannot put one around a turn: upgrade agentbus on this machine", false
	}
	return "", w.NoSockets
}

// folderPath is the path of the folder a job names: by reference, from this
// runner's folders; or, for a job stored before references, its path,
// which the runner registers. ok is false when the reference is not one of
// this machine's.
func (r *Runner) folderPath(path, ref, machine string) (string, bool) {
	switch {
	case ref != "":
		if r.cfg.Folders == nil || machine != r.cfg.Folders.Machine() {
			return "", false
		}
		return r.cfg.Folders.Path(ref)
	case path != "" && r.cfg.Folders != nil:
		if _, err := r.cfg.Folders.Register(path); err != nil {
			return "", false
		}
	}
	return path, true
}

// useFolders stamps each folder of this machine that job works in as used
// now (folders.Use), so a folder in use stays listed: a turn, which makes or
// opens its copy, an apply and its preview, an update and a command. A
// folder job registers its folder, which stamps it; a close or a discard
// ends work, and a home files job reads the machine's home, so neither is a
// use.
func (r *Runner) useFolders(job queue.Job) {
	f := r.cfg.Folders
	if f == nil || job.Spec.Machine != f.Machine() {
		return
	}
	switch job.Kind {
	case queue.KindTurn, queue.KindApply, queue.KindPreview, queue.KindUpdate, queue.KindExec:
	default:
		return
	}
	var refs []string
	for _, p := range job.Spec.Places() {
		refs = append(refs, p.Ref)
	}
	if len(refs) == 0 {
		return
	}
	if err := f.Use(refs...); err != nil {
		r.cfg.Logf("folders.use job=%s: %v", job.ID, err)
	}
}

// folderUnknown refuses a job whose folder reference this runner does not hold.
const folderUnknown = "this runner does not hold the folder the job names; a session runs on its folder's machine, and GET /api/v0/folders lists each folder with its machine"

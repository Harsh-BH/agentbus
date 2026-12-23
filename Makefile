.PHONY: test gate gate-fast gate-rest gate-group gate-groups launch-check

# Unit tests: seconds. Tests that start child processes or wait on real time
# carry the integration build tag and run in the gate.
test:
	go test ./...

# The test load, set here only, from the machine's CPUs (getconf answers on
# macOS and Linux). A test of the gate is several processes at once: its
# control, its runners and their agents, under -race, with SQLite most of
# the CPU. So the load is counted in tests per CPU.
#
# TEST_P: test packages at once, one per CPU (go test's own default for -p,
# written here so the whole load is in one place).
# TEST_PARALLEL: tests marked t.Parallel at once in each package: half the
# CPUs, at least 2 and at most 4.
#
# On a 10-core Mac that is -p 10 -parallel 4, as before: 10 cmd/agentbus
# tests at once starved control past a runner's 45-second wait and failed
# two tests; 4 at a time ran the package in 556s, against 1655s one at a
# time (2026-12-15). macOS CI has 3 cores, and it ran -p 3 -parallel 4: up
# to 12 tests on 3 CPUs in gate-rest, and 4 in each group. A wait with a
# timeout of its own then ran past it (a runner's 5-second probe of a fake
# CLI, whose changed answer landed in TestRunRefusals), and api ran 1785 to
# 2284s of its 40-minute -timeout. Now 3 cores run -p 3 -parallel 2, and 4
# cores (Ubuntu CI) -p 4 -parallel 2. Override NCPU to try another load.
NCPU := $(shell getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)
TEST_P := $(NCPU)
HALF_NCPU := $(shell expr $(NCPU) / 2)
TEST_PARALLEL := $(shell if [ $(HALF_NCPU) -lt 2 ]; then echo 2; elif [ $(HALF_NCPU) -gt 4 ]; then echo 4; else echo $(HALF_NCPU); fi)
TEST_LOAD := -p $(TEST_P) -parallel $(TEST_PARALLEL)

# The gate: run before every commit. CI runs the same steps.
# -timeout is per test binary: 40m since 2026-11-29, as cmd/agentbus alone ran past 20m on a loaded Mac.
gate:
	@git rev-parse --is-inside-work-tree >/dev/null 2>&1 || { echo "make gate: run it inside a git checkout (it lists the Go files with git ls-files)"; exit 1; }
	@out=$$(gofmt -l $$(git ls-files '*.go') </dev/null); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	go vet ./...
	go vet -tags integration ./...
	go test -race $(RACE_SKIP) -tags integration -timeout 40m $(TEST_LOAD) ./...
	# The launch golden again with the temp folder at /tmp, as on Linux: a mask
	# that differs there fails here too (c86277a passed on the Mac, failed in CI).
	# A Copy turn's wall does not allow writing /tmp: there it is left to CI,
	# whose Linux gate runs every test with /tmp as its temp folder.
	@if d=$$(mktemp -d /tmp/agentbus-gate.XXXXXX 2>/dev/null); then rmdir "$$d"; \
		echo "TMPDIR=/tmp go test -tags integration -count=1 -run '^TestLaunchGolden\$$' ./cmd/agentbus"; \
		TMPDIR=/tmp go test -tags integration -count=1 -run '^TestLaunchGolden$$' ./cmd/agentbus; \
	else echo "make gate: skipped the launch golden with TMPDIR=/tmp: /tmp is not writable here (a Copy turn's wall); CI's Linux gate runs it with /tmp as the temp folder"; fi
	go build ./cmd/agentbus

# make gate-fast is make gate with SQLite's own code, modernc.org/sqlite and
# its C library modernc.org/libc, left out of the race detector; every package
# of ours is still checked. It is for the Mac landing gate and builders' runs:
# SQLite's code under the race detector was most of the gate's time (api's 15
# slowest tests: 73 s against 19 s, 2026-12-23). It does not see a race with
# one or both sides inside SQLite's code, such as a []byte argument changed
# while the driver copies it or one handle used by two goroutines, nor, in
# those two packages, what -race's checkptr would. So CI's Linux gate keeps
# the full check and never runs this one (tools/gatecheck). RACE_SKIP is empty in make gate; gate-fast runs
# the gate's own recipe with it set, so the two cannot drift.
RACE_SKIP :=
FAST_RACE_SKIP := -gcflags=modernc.org/sqlite/...=-race=0 -gcflags=modernc.org/libc/...=-race=0
gate-fast: RACE_SKIP := $(FAST_RACE_SKIP)
gate-fast: gate

# CI runs the gate in parts (.github/workflows/ci.yml on Linux, macos.yml on
# macOS), so no one go test runs
# near its -timeout: gate-rest is the gate without the tests of $(GROUPED), and
# gate-group G=k runs group k of those, with its own -timeout. tools/testgroups
# puts each test in one group by a hash of its name. Locally, make gate runs
# every test as before. (2026-12-14: cmd/agentbus ran past 40m on macOS.)
# 2026-12-23: gate-rest took 20 to 24 minutes on Ubuntu CI, each group 3 to
# 6, so the packages that held most of gate-rest's tests joined cmd/agentbus
# (alone, with -p 1 -parallel 2: api 416s, queue 374s, runner 235s, store
# 196s, replay 195s, jobs 116s; every other package 50s or less). wall and
# run stay in gate-rest, which macos.yml runs with AGENTBUS_WALL_REQUIRED=1.
# tools/gatecheck runs these targets and checks every test runs exactly once.
TEST_GROUPS := 8
GROUPED := ./cmd/agentbus ./api ./runner ./queue ./store ./replay ./jobs

gate-rest:
	@git rev-parse --is-inside-work-tree >/dev/null 2>&1 || { echo "make gate-rest: run it inside a git checkout (it lists the Go files with git ls-files)"; exit 1; }
	@out=$$(gofmt -l $$(git ls-files '*.go') </dev/null); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	go vet ./...
	go vet -tags integration ./...
	go run ./tools/testgroups -n $(TEST_GROUPS) -check -tags integration $(GROUPED)
	go test -race -tags integration -timeout 40m $(TEST_LOAD) $$(go list -tags integration ./... | grep -vx "$$(go list -tags integration $(GROUPED))")
	@if d=$$(mktemp -d /tmp/agentbus-gate.XXXXXX 2>/dev/null); then rmdir "$$d"; \
		echo "TMPDIR=/tmp go test -tags integration -count=1 -run '^TestLaunchGolden\$$' ./cmd/agentbus"; \
		TMPDIR=/tmp go test -tags integration -count=1 -run '^TestLaunchGolden$$' ./cmd/agentbus; \
	else echo "make gate-rest: skipped the launch golden with TMPDIR=/tmp: /tmp is not writable here (a Copy turn's wall); CI's Linux gate runs it with /tmp as the temp folder"; fi
	go build ./cmd/agentbus

gate-group:
	@case "$(G)" in ''|*[!0-9]*) echo "make gate-group: name the group, G=1 to $(TEST_GROUPS)"; exit 2;; esac
	@run=$$(go run ./tools/testgroups -n $(TEST_GROUPS) -g $(G) -tags integration $(GROUPED)) || exit 1; \
		echo "go test -race -tags integration -timeout 40m $(TEST_LOAD) -run <group $(G) of $(TEST_GROUPS)> $(GROUPED)"; \
		go test -race -tags integration -timeout 40m $(TEST_LOAD) -run "$$run" $(GROUPED)

# Every group, one after another, each its own go test: macos.yml runs
# this in one job, as GitHub gives this plan few macOS machines at once. A
# failed group does not stop the next.
gate-groups:
	@failed=; for g in $$(seq 1 $(TEST_GROUPS)); do $(MAKE) --no-print-directory gate-group G=$$g || failed="$$failed $$g"; done; \
		if [ -n "$$failed" ]; then echo "make gate-groups: group(s)$$failed failed"; exit 1; fi

# The launch check (tools/launch-check.sh) on this checkout: a release folder
# packed from it, installed with its own install.sh, then a first session, a
# review and an apply through the public API, with a fake claude. CI runs it in
# its wall job, so a changed route or flag fails the change that made it. The
# wall's tools must be on PATH (tools/ci-srt.sh installs srt), or this
# platform's tools bundle in build/tools (tools/pack-tools.sh). Not from an
# agent's Copy or Sandbox turn: its wall cannot start inside another.
LAUNCH_CHECK_VERSION := 0.0.0-checkout
launch-check:
	sh tools/pack-checkout.sh build/launch-check $(LAUNCH_CHECK_VERSION)
	AGENTBUS_INSTALL_SH="$(CURDIR)/install.sh" AGENTBUS_RELEASE_URL="file://$(CURDIR)/build/launch-check" \
		AGENTBUS_VERSION=$(LAUNCH_CHECK_VERSION) sh tools/launch-check.sh

# Contributing to AgentBus

This guide is for people who change AgentBus's code. Using it? Read `README.md`. Coding agents also
read `AGENTS.md`.

AgentBus runs the coding agents you already have and tracks every step. It sits between your
agents and the model vendors, keeps a record of each turn and its cost, and runs each session in
its own copy of your folder.

Read `DESIGN_PRINCIPLES.md` before you design a change. Reviews check against it.

## Build and run it

You need Go 1.27.5 or later, and `claude`, `codex`, `agy` or `opencode` installed to run a real turn.

```sh
go build ./cmd/agentbus && ./agentbus version
```

Start it:

```sh
./agentbus up -open
```

A source build has no cockpit until you pack one (`tools/pack-cockpit.sh TAG` or
`tools/pack-cockpit.sh --from DIR`, then `go build`). Without that, `up` prints how to get a
release and serves the API; `-open` does not open a UI.

The Quickstart in [README.md](README.md) walks a first run from nothing to two vendors talking
about the same work.

## Run the tests

Use the fast unit tests while you work:

```sh
make test
```

Run the gate before you commit. CI runs the same steps on Linux, and a maintainer runs
`make gate-fast` (below) on a Mac before a landing. GitHub's macOS jobs are advisory:

```sh
make gate
```

The gate runs gofmt on tracked files, `go vet` with and without the integration build tag, every
test with `-race`, and the build. Tests that start a child process or wait on real time carry the
`integration` build tag and run only in the gate. Put a new test of that kind in a
`*_integration_test.go` file.

`make gate-fast` runs the same gate with SQLite's own code left out of the race detector, which is
most of the slow tests' time. It misses a race that reaches into SQLite, such as one database handle
used by two goroutines. CI's Linux gate runs the full check, which catches those.

## Launch check

`tools/launch-check.sh` installs AgentBus as a person would, starts `agentbus up`, and drives a
first session through the public API: a Copy turn, a Sandbox turn under a rule that forbids
edits, a review of the Copy turn by a second agent, and an Apply. It prints one PASS or FAIL line
per step and exits 0 only when every step passed.

```sh
sh tools/launch-check.sh            # install.sh, from the latest GitHub release
sh tools/launch-check.sh --brew     # Homebrew (staysup/tap), on macOS
sh tools/launch-check.sh --vm       # the same, inside the running Lima VM agentbus-dev
sh tools/launch-check.sh --real     # real agents: claude on your Claude subscription
```

Set `AGENTBUS_VERSION=0.6.10` (say) and the install step fails unless that build is the one
installed, by install.sh or by Homebrew.

It works in a scratch folder of its own: the install (install.sh's), its own `AGENTBUS_HOME`, the
project and the logs. Your data folder is never read. It stops what it started and fails the
`stop` step if any of it still runs. When every step passed it removes the scratch folder (keep it
with `--keep`); after a FAIL it keeps it and prints where. Homebrew's install stays installed.

Without `--real`, a fake `claude` stands in. It runs no model and needs no sign-in: it writes the
file its prompt names only when the flags AgentBus gave it let Claude Code edit. So the Sandbox
step checks what AgentBus tells the agent, and `--real` checks what Claude Code then does. With
`--real` the check uses Claude Code's own login on this machine: run `claude auth login` first.

A run that ends early stops the turn it was waiting on before it stops `agentbus up`.

CI runs the check on every change, in its wall job. To run the same thing on your checkout, with
srt on your PATH or this platform's tools bundle built (`tools/pack-tools.sh darwin_arm64`, say):

```sh
make launch-check
```

A change to a route, a flag or a reply that the check uses changes `tools/launch-check.sh` too.

To check another local build with install.sh, put a release tarball and its `checksums.txt` in a
folder and point install.sh at it:

```sh
AGENTBUS_INSTALL_SH=$PWD/install.sh AGENTBUS_RELEASE_URL=file:///tmp/dist \
  AGENTBUS_VERSION=0.6.10-local sh tools/launch-check.sh
```

Copy and Sandbox need srt's wall, which cannot start inside another wall: run the check from your
own terminal, not from an agent's Copy or Sandbox turn.

## Releases

A release is made by GitHub Actions when a maintainer pushes a `v*` tag.
[RELEASING.md](RELEASING.md) has the steps.

## House rules

- One change per pull request. Keep it small.
- A fix comes with a test that fails before the fix and passes after it.
- `make gate` passes, which includes gofmt and `go vet`. Format with `gofmt -w` before you commit.
- The pull request says what you changed, why, what you ran to check it, and which coding agents
  you used and what you checked yourself. The pull request template asks for each.
- A change users will notice adds one file in `changes/`, one line per change
  ([changes/README.md](changes/README.md) says how). Never edit `CHANGELOG.md`: the release
  joins the files into it.
- A new dependency needs a reason in the commit message. Code shipped in the binary is listed in
  [THIRD_PARTY.md](THIRD_PARTY.md).
- Read the code rules in [AGENTS.md](AGENTS.md) before a change that touches the gateway, a runner,
  or an adapter.

## Adding a harness or an adapter

Two extension points have their own package docs, and they are the place to start:

- **A harness** is a coding agent that AgentBus runs. The "To add a harness" paragraph in
  [`harness/harness.go`](harness/harness.go) lists the steps: a type that implements `Harness`, an entry in the
  registry, and its cases in the launch test.
- **An adapter** knows one vendor's API format and turns its requests and replies into events. The contract is
  stated in [`adapter/adapter.go`](adapter/adapter.go).

## Pick a task

Open an issue for what you found, then a pull request that fixes it. Issues marked
`good first issue` are small and self-contained, with a starting point in the code. Say on the
issue that you are taking it, so two people don't fix the same thing.

## Usage reports

Used AgentBus on your own real work? Open an issue with the Usage report template: what you
ran, what worked, what got in the way, and what you would change first. Specifics beat praise.
A good report counts as much as a pull request.

## Before we look at a pull request

These rules hold from 2026-11-30.

- **Keep to 2 open pull requests at a time, as a rule of thumb,** so reviews keep up. If you have more ready, say so on the issue.
- **One approving review from another contributor first.** Read someone else's pull request, run
  it, and say what you checked. We read the reviews as closely as the code.
- **We still do the final check and the merge.**

## License

AgentBus is source-available under the Functional Source License, FSL-1.1-ALv2. Each release
becomes Apache 2.0 two years after it is published.

By contributing, you agree that your contribution may be released under the FSL-1.1-ALv2 and also
under the MIT License.

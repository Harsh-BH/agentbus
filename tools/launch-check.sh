#!/bin/sh
# launch-check: install AgentBus as a person would, start it, and drive a
# first session through the public API only. One PASS or FAIL line per step.
#
#   tools/launch-check.sh              install with install.sh (the GitHub release)
#   tools/launch-check.sh --brew       install with Homebrew (staysup/tap), macOS
#   tools/launch-check.sh --vm         run it in the Lima VM agentbus-dev (--vm=NAME for another);
#                                      the VM must be running: this never starts it
#   tools/launch-check.sh --real       real agents: claude on your Claude subscription,
#                                      connected through the API (it prints a link and asks
#                                      for the code); without it a fake claude stands in
#   tools/launch-check.sh --keep       keep the scratch folder even when every step passes
#   tools/launch-check.sh --remote-runner
#                                      also join the Lima VM agentbus-dev to this check's
#                                      control as a second machine (--remote-runner=NAME
#                                      for another VM), and run work there; see below
#
# Settings, all optional:
#   AGENTBUS_INSTALL_SH   install.sh to run: a URL or a path; GitHub main when unset
#   AGENTBUS_VERSION      the version that must be installed, such as 0.6.10;
#                         install.sh installs that one, and the install step
#                         fails on any other (Homebrew's too)
#   AGENTBUS_RELEASE_URL  passed to install.sh, so it can install a local build:
#                         AGENTBUS_RELEASE_URL=file:///tmp/dist AGENTBUS_VERSION=0.6.10-local
#
# Everything goes in one scratch folder: the install (install.sh), the data
# folder and the runner's folder (its own AGENTBUS_HOME and
# AGENTBUS_RUNNER_HOME, never yours), the project folder and the
# logs. Homebrew installs where Homebrew does, and the install stays. The check
# stops what it started and checks that nothing of it still runs. It needs sh,
# curl and tar; --real also needs claude on PATH, and --remote-runner limactl.
#
# The steps, each needing the one before:
#   install   AgentBus is installed and prints its version (AGENTBUS_VERSION's, when set)
#   up        agentbus up answers on its own port and data folder
#   agents    two saved agents: an author and a reviewer
#   session   a Copy workspace of the project and a first session in it
#   copy      a Copy turn writes copy.txt in its copy, not in the project
#   sandbox   a Sandbox turn writes a file; then, under a rule that forbids
#             edits, another Sandbox turn writes none
#   review    the reviewer reviews the Copy turn and finishes
#   apply     Apply writes copy.txt into the project
#   stop      up and its runner stop, and nothing of this check still runs
#
# --remote-runner adds these steps, after apply. They check a runner on
# another machine joining a control, as AGENTS.md asks before each release.
# The VM gets the same version this machine got: the same install.sh, the
# same AGENTBUS_VERSION, and for a file:// AGENTBUS_RELEASE_URL the release's
# checksums.txt and Linux tarballs, copied into the VM. Control is up with
# -host host.lima.internal, still on loopback only. No sign-in goes to the VM.
# The VM is shared: the check starts it only when it is stopped, and then
# stops it at the end. It works in one scratch folder there and never touches
# the VM's own agentbus-runner or its data. Do not run it beside a gate on
# this machine: the VM takes much of its CPU.
#   vm-install    the VM installs AgentBus, the same version as this machine
#   vm-join       agentbus join on the VM; the check approves it with the code
#                 join shows (POST /api/v0/runners/pending/{id}/approve)
#   vm-runner     the runner command join prints is started, and the runner
#                 is online with a Linux machine of its own (GET /api/v0/runners/{id})
#   vm-action     a folder.list machine action on that machine is done
#   vm-workspace  a Direct workspace on a folder of the VM: its folder.check
#                 machine action names the workspace once done
#   vm-turn       a shell turn there reads a file of that folder and writes
#                 one; the file is on the VM
#   vm-stop       the VM's runner stops, its scratch folder goes, nothing of
#                 the check runs there, and the VM stops if the check started it
# The join code, tokens and sign-in links are never printed.
set -u
umask 077

say() { printf '%s\n' "$*"; }

install=script
real=no
keep=no
vm=
rvm=
for a do
  shift
  case "$a" in
    --brew) install=brew ;;
    --install-sh) install=script ;;
    --real) real=yes ;;
    --keep) keep=yes ;;
    --vm) vm=agentbus-dev; continue ;;
    --vm=*) vm=${a#--vm=}; continue ;;
    --remote-runner) rvm=agentbus-dev; continue ;;
    --remote-runner=*) rvm=${a#--remote-runner=}; continue ;;
    -h | --help) sed -n '2,/^[^#]/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) say "launch-check: unknown flag $a (see --help)" >&2; exit 2 ;;
  esac
  set -- "$@" "$a"
done

if [ -n "$rvm" ]; then
  [ -z "$vm" ] || { say "launch-check: --remote-runner drives the VM from this machine; it cannot run inside --vm" >&2; exit 2; }
  command -v limactl >/dev/null 2>&1 || { say "FAIL vm-install: limactl is not installed"; exit 1; }
fi

# --vm: the same check, inside the VM, with the same flags but --vm.
if [ -n "$vm" ]; then
  [ "$install" = script ] || { say "launch-check: --brew is macOS only; the VM installs with install.sh" >&2; exit 2; }
  command -v limactl >/dev/null 2>&1 || { say "FAIL vm: limactl is not installed"; exit 1; }
  if [ "$(limactl list --format '{{.Status}}' "$vm" 2>/dev/null)" != Running ]; then
    say "FAIL vm: $vm is not running; start it with: limactl start $vm"
    exit 1
  fi
  exec limactl shell "$vm" env \
    "AGENTBUS_INSTALL_SH=${AGENTBUS_INSTALL_SH:-}" \
    "AGENTBUS_VERSION=${AGENTBUS_VERSION:-}" \
    "AGENTBUS_RELEASE_URL=${AGENTBUS_RELEASE_URL:-}" \
    sh -s -- "$@" < "$0"
fi
# limactl passes unset settings as empty ones; install.sh reads empty as unset
# except for these two.
[ -n "${AGENTBUS_VERSION:-}" ] || unset AGENTBUS_VERSION
[ -n "${AGENTBUS_RELEASE_URL:-}" ] || unset AGENTBUS_RELEASE_URL

for t in curl tar; do
  command -v "$t" >/dev/null 2>&1 || { say "FAIL install: $t is needed"; exit 1; }
done

tmp=$(mktemp -d "${TMPDIR:-/tmp}/agentbus-launch.XXXXXX") || { say "FAIL install: no scratch folder"; exit 1; }
tmp=$(cd "$tmp" && pwd -P)
home=$tmp/data/agentbus
runner=$tmp/data/agentbus-runner
proj=$tmp/project
fake=$tmp/fake
mkdir -p "$proj" "$fake" "$tmp/data"
say "launch-check: scratch folder $tmp"

ab=
ab_version=
inflight=
uppid=
port=
base=
why=

# api METHOD PATH [BODY [HEADER]]: one call with up's token; HEADER in place of
# If-Match: *, such as If-None-Match: * for a new secret. Sets code and resp.
api() {
  if [ $# -ge 3 ]; then
    code=$(curl -sS -o "$tmp/resp" -w '%{http_code}' -X "$1" -H @"$tmp/auth" \
      -H 'Content-Type: application/json' -H "${4:-If-Match: *}" --data-binary "$3" "$base$2" 2>>"$tmp/curl.log") || code=000
  else
    code=$(curl -sS -o "$tmp/resp" -w '%{http_code}' -X "$1" -H @"$tmp/auth" "$base$2" 2>>"$tmp/curl.log") || code=000
  fi
  resp=$(cat "$tmp/resp" 2>/dev/null)
}

# field NAME: the first "NAME":"value" in resp. Enough for the ids and words
# this check reads; it is no JSON parser.
field() {
  printf '%s' "$resp" | grep -o "\"$1\": *\"[^\"]*\"" | head -n 1 | sed 's/^[^:]*: *"//; s/"$//'
}

# new_workspace MODE [FOLDER MACHINE]: a workspace in MODE of the project,
# or of FOLDER on MACHINE. Sets ws, or why with the refusal's own words, and
# ws_check to the folder check's id when the request answered with one. A typed folder is checked on its machine
# first: the request answers 202 with the check, and the workspace is made
# once the machine's runner registers the folder (GET
# /api/v0/machine-actions/{id}, kind folder.check: queued, then done or
# refused). The
# wait follows the event stream, never a timer: the check is read again at
# each line the stream sends, an event or its ping (every 15 s), so a
# registration is seen as its event lands and a refusal, which writes no
# event, within one ping. At most 60 s.
new_workspace() {
  ws=
  ws_check=
  why=
  rm -f "$tmp/events"
  mkfifo "$tmp/events" || { why="no fifo for the event stream"; return 1; }
  curl -sN --noproxy '*' --max-time 75 -H @"$tmp/auth" "$base/api/v0/events" > "$tmp/events" 2>>"$tmp/curl.log" &
  streampid=$!
  exec 3< "$tmp/events"
  new_workspace_wait "$@"
  rc=$?
  kill "$streampid" 2>/dev/null
  wait "$streampid" 2>/dev/null
  exec 3<&-
  rm -f "$tmp/events"
  return $rc
}

new_workspace_wait() {
  if [ $# -ge 3 ]; then
    api POST /api/v0/workspaces "{\"folder\":\"$2\",\"machine\":\"$3\",\"mode\":\"$1\"}"
  else
    api POST /api/v0/workspaces "{\"folder\":\"$proj\",\"mode\":\"$1\"}"
  fi
  case "$code" in
    201) ws=$(field workspace) ;;
    202)
      job=$(field id)
      [ -n "$job" ] || { why="POST /api/v0/workspaces ($1) answered 202 with no check: $resp"; return 1; }
      ws_check=$job
      until=$(($(date +%s) + 60))
      while :; do
        api GET "/api/v0/machine-actions/$job"
        [ "$code" = 200 ] || { why="GET /api/v0/machine-actions/$job answered $code: $resp"; return 1; }
        case "$(field state)" in
          done) ws=$(field workspace); break ;;
          refused) why="the folder check refused the workspace ($1): $(field refused)"; return 1 ;;
        esac
        [ "$(date +%s)" -lt "$until" ] || { why="the folder check $job was still queued after 60 s"; return 1; }
        IFS= read -r _ <&3 || { why="the event stream ended while the folder check $job was queued"; return 1; }
      done
      ;;
    *) why="POST /api/v0/workspaces ($1) answered $code: $resp"; return 1 ;;
  esac
  [ -n "$ws" ] || { why="POST /api/v0/workspaces ($1) named no workspace: $resp"; return 1; }
}

# wait_turn ID SECONDS: until the turn has ended. Sets state.
wait_turn() {
  n=0
  while [ "$n" -lt "$2" ]; do
    api GET "/api/v0/turns/$1"
    state=$(field state)
    case "$state" in completed | failed | canceled) return 0 ;; esac
    sleep 1
    n=$((n + 1))
  done
  return 1
}

# new_session MODE: a workspace of the project in MODE (new_workspace) and a
# session in it. Sets ws and session.
new_session() {
  new_workspace "$1" || return 1
  api POST /api/v0/sessions "{\"workspace\":\"$ws\"}"
  session=$(field session)
  [ "$code" = 201 ] && [ -n "$session" ] || { why="POST /api/v0/sessions answered $code: $resp"; return 1; }
}

# run_turn AGENT PROMPT: a turn in session, waited for. Sets turn and state.
# The prompt must hold no " or \.
run_turn() {
  api POST /api/v0/turns "{\"session\":\"$session\",\"agent\":\"$1\",\"prompt\":\"$2\"}"
  turn=$(field turn)
  [ "$code" = 202 ] && [ -n "$turn" ] || { why="POST /api/v0/turns answered $code: $resp"; return 1; }
  inflight=$turn
  wait_turn "$turn" "$turn_wait" || { why="turn $turn did not end in ${turn_wait}s (state $state)"; return 1; }
  inflight=
  [ "$state" = completed ] || { why="turn $turn ended $state: $(field error)"; return 1; }
}

# The fake claude. It runs no model: it does what the prompt's first words
# say, as far as the flags AgentBus gave it allow, and prints the result line
# claude -p --output-format json prints.
#   launch-check write FILE   writes FILE when the flags let Claude Code edit
#                             (bypassPermissions, or an Edit rule), else not
#   Review ... turn T ...     reads GET /api/v0/turns/T/diff through the
#                             call_api tool of the tool server its
#                             --mcp-config file names, with the token in that
#                             file, and fails when it cannot
write_fake() {
  cat > "$fake/claude" <<'FAKE'
#!/bin/sh
case "${1:-}" in
  --version) echo "2.1.332 (Claude Code)"; exit 0 ;;
  auth) echo '{"loggedIn":true}'; exit 0 ;;
esac
# Claude Code may edit under --permission-mode bypassPermissions, or with an
# Edit rule in --allowedTools (--disallowedTools holds Edit rules too).
edit=no
prev=
mcp=
for a do
  case "$prev $a" in
    "--permission-mode bypassPermissions") edit=yes ;;
    "--allowedTools Edit("* | "--allowedTools "*",Edit("*) edit=yes ;;
  esac
  [ "$prev" = --mcp-config ] && mcp=$a
  prev=$a
done
# The prompt is on stdin, and --mcp-config names a file of the turn's own, so
# neither is on the command line (0.7.1, harness/claude.go).
prompt=$(cat)
[ ! -f "$mcp" ] || mcp=$(cat "$mcp")
result() {
  printf '{"type":"result","subtype":"success","is_error":false,"result":"%s","session_id":"launch-check-fake"}\n' "$1"
}
case "$prompt" in
  "launch-check write "*)
    f=${prompt#launch-check write }
    if [ "$edit" = yes ]; then
      echo "written by the launch check" > "$f"
      result "wrote $f"
    else
      result "not allowed to edit $f"
    fi ;;
  Review*)
    t=$(printf '%s' "$prompt" | grep -o 't_[0-9a-f]\{16\}' | head -n 1)
    [ -n "$t" ] || { echo "no turn in the review prompt" >&2; exit 1; }
    # claude's --mcp-config holds the config, its header naming
    # ${AGENTBUS_TOKEN}, which Claude Code fills from its environment: the
    # turn's key. Every agent's CLI gets it and AGENTBUS_URL, control's
    # address (since 0.7.2), and no other AgentBus variable. The process
    # sweep's tag (AGENTBUS_TURN, AGENTBUS_WORKSPACE, AGENTBUS_WITHIN, proctag/) is in
    # every process a turn starts, by design, so it is not counted.
    [ -n "$mcp" ] || { echo "no tool server in --mcp-config" >&2; exit 1; }
    env | grep '^AGENTBUS_' | grep -v '^AGENTBUS_\(TOKEN\|URL\|TURN\|WORKSPACE\|WITHIN\)=' | grep -q . && { echo "an AGENTBUS_ variable besides the key, the address and the process tag reached the turn" >&2; exit 1; }
    url=$(printf '%s' "$mcp" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
    h=$(printf '%s' "$mcp" | sed -n 's/.*"Authorization":"\(Bearer [^"]*\)".*/Authorization: \1/p' | sed "s/\${AGENTBUS_TOKEN}/${AGENTBUS_TOKEN:-}/")
    [ -n "$url" ] && [ -n "$h" ] || { echo "no tool server address or key in --mcp-config" >&2; exit 1; }
    # -f: an HTTP error from the tool server fails the review. The reply
    # must be a JSON-RPC result with content, and not a tool error: a body
    # of any other shape (an error page, a JSON-RPC error) fails it too.
    r=$(printf '%s\n' "$h" | curl -fsS --noproxy '*' --max-time 30 -H @- -H 'Content-Type: application/json' --data-binary \
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"call_api\",\"arguments\":{\"method\":\"GET\",\"path\":\"/api/v0/turns/$t/diff\"}}}" "$url") ||
      { echo "call_api GET /api/v0/turns/$t/diff failed: the tool server answered with an HTTP error" >&2; exit 1; }
    # Read with every blank taken out, so spacing cannot hide a tool error,
    # and whole: a reply cut after its start is not a result.
    c=$(printf '%s' "$r" | tr -d ' \t\r\n')
    case "$c" in
      *'"isError":true'* | *'"error":{'*) echo "call_api GET /api/v0/turns/$t/diff failed" >&2; exit 1 ;;
      '{"jsonrpc":"2.0","id":1,"result":{"content":['*'}]'*'}}') ;;
      *) echo "call_api GET /api/v0/turns/$t/diff failed: the reply is not a JSON-RPC result" >&2; exit 1 ;;
    esac
    result "reviewed $t: safe to apply" ;;
  *) result "nothing to do" ;;
esac
FAKE
  chmod 755 "$fake/claude"
}

# get_install_sh puts install.sh (AGENTBUS_INSTALL_SH, or GitHub main's) in
# the scratch folder, once.
get_install_sh() {
  [ ! -s "$tmp/install.sh" ] || return 0
  src=${AGENTBUS_INSTALL_SH:-https://raw.githubusercontent.com/staysup/agentbus/main/install.sh}
  case "$src" in
    http://* | https://* | file://*) curl -fsSL -o "$tmp/install.sh" "$src" || { why="could not download $src"; return 1; } ;;
    *) cp "$src" "$tmp/install.sh" || { why="no install.sh at $src"; return 1; } ;;
  esac
}

step_install() {
  case "$install" in
    brew)
      command -v brew >/dev/null 2>&1 || { why="brew is not installed"; return 1; }
      brew install staysup/tap/agentbus > "$tmp/install.log" 2>&1 || { why="brew install failed; see $tmp/install.log"; return 1; }
      ab="$(brew --prefix)/bin/agentbus" ;;
    script)
      get_install_sh || return 1
      AGENTBUS_INSTALL_DIR="$tmp/bin" sh "$tmp/install.sh" > "$tmp/install.log" 2>&1 ||
        { why="install.sh failed: $(tail -n 3 "$tmp/install.log")"; return 1; }
      ab="$tmp/bin/agentbus" ;;
  esac
  v=$("$ab" version 2>&1) || { why="$ab version failed: $v"; return 1; }
  ab_version=$v
  say "  $v"
  # With AGENTBUS_VERSION set, the build installed must be that one: a tap or
  # a release that still names the last version would pass every step.
  if [ -n "${AGENTBUS_VERSION:-}" ]; then
    case "$v" in
      "agentbus ${AGENTBUS_VERSION#v} "*) ;;
      *) why="installed $v, want ${AGENTBUS_VERSION#v}"; return 1 ;;
    esac
  fi
}

step_up() {
  # A port nothing answers on.
  port=$((20000 + $$ % 20000))
  while curl -s -o /dev/null "http://127.0.0.1:$port/"; do port=$((port + 1)); done
  base="http://127.0.0.1:$port"
  path=$PATH
  if [ "$real" = no ]; then
    write_fake
    path="$fake:$PATH"
  fi
  # Without ANTHROPIC_BASE_URL: an agent's session that runs this check sets
  # it to its own gateway, and agentbus then refuses every claude turn.
  # Started from a shell that exits at once, so up is not this script's
  # child: once it stops, the system reaps it, and kill -0 says it is gone.
  # With --remote-runner, up also answers to host.lima.internal, the name
  # the VM reaches this machine's loopback by: control refuses any other
  # Host on loopback. It still listens on loopback only.
  set -- -listen "127.0.0.1:$port"
  [ -z "$rvm" ] || set -- "$@" -host host.lima.internal
  uppid=$(env -u ANTHROPIC_BASE_URL PATH="$path" AGENTBUS_HOME="$home" AGENTBUS_RUNNER_HOME="$runner" \
    sh -c 'ab=$1 log=$2; shift 2; "$ab" up "$@" > "$log" 2>&1 & echo $!' sh "$ab" "$tmp/up.log" "$@")
  n=0
  while [ "$n" -lt 60 ]; do
    if [ -s "$home/token" ]; then
      [ -f "$tmp/auth" ] || sed 's/^/Authorization: Bearer /' "$home/token" > "$tmp/auth"
      # Ready means a machine is online too: since 0.6.11 a workspace on a
      # path is checked by the machine that holds it, and up's own runner
      # reports a moment after the API answers (seen in the VM, 2026-12-04).
      api GET /api/v0/runners
      [ "$code" = 200 ] && printf "%s" "$resp" | grep -q "\"online\": *true" && return 0
    fi
    kill -0 "$uppid" 2>/dev/null || { why="agentbus up stopped: $(tail -n 3 "$tmp/up.log")"; return 1; }
    sleep 1
    n=$((n + 1))
  done
  why="agentbus up did not answer on $base with a machine online in 60s; see $tmp/up.log"
  return 1
}

step_agents() {
  if [ "$real" = no ]; then
    # The fake runs no model, so the key is never used: a turn on api
    # access only needs one set.
    api PUT /api/v0/secrets/model/anthropic '{"value":"Launch-Check-No-Key-0"}' 'If-None-Match: *'
    [ "$code" = 200 ] || { why="setting the Anthropic key answered $code: $resp"; return 1; }
    access=api
  else
    command -v claude >/dev/null 2>&1 || { why="--real needs claude on PATH"; return 1; }
    claude_logged_in || return 1
    access=subscription
  fi
  api POST /api/v0/agents "{\"mode\":\"copy\",\"name\":\"Launch author\",\"harness\":\"claude\",\"access\":\"$access\"}"
  author=$(field id)
  [ "$code" = 201 ] && [ -n "$author" ] || { why="saving the author answered $code: $resp"; return 1; }
  model=
  [ "$real" = no ] || model=',"model":"haiku"'
  api POST /api/v0/agents "{\"mode\":\"copy\",\"name\":\"Launch reviewer\",\"harness\":\"claude\",\"access\":\"$access\"$model}"
  reviewer=$(field id)
  [ "$code" = 201 ] && [ -n "$reviewer" ] || { why="saving the reviewer answered $code: $resp"; return 1; }
}

# claude_logged_in checks that Claude Code is logged in on this machine: a
# plan turn uses the tool's own login, since Connect was removed (0.6.11).
claude_logged_in() {
  claude auth status >/dev/null 2>&1 || { why="claude is not logged in here: run claude auth login"; return 1; }
}

step_session() {
  echo "the project of the launch check" > "$proj/README.md"
  new_session copy || return 1
  copy_ws=$ws
  copy_session=$session
}

step_copy() {
  session=$copy_session
  run_turn "$author" "launch-check write copy.txt" || return 1
  copy_turn=$turn
  api GET "/api/v0/turns/$copy_turn/changes"
  case "$resp" in *'"copy.txt"'*) ;; *) why="turn $copy_turn changed no copy.txt: $resp"; return 1 ;; esac
  [ ! -e "$proj/copy.txt" ] || { why="copy.txt reached the project before Apply"; return 1; }
}

step_sandbox() {
  new_session sandbox || return 1
  # First a Sandbox turn under the default rules, which allow edits: it must
  # write, or the turn below could pass for a reason other than the rule.
  p="launch-check write allowed.txt"
  [ "$real" = no ] || p="Use your Edit or Write tool, not the shell, to create the file allowed.txt holding the word hello."
  run_turn "$author" "$p" || return 1
  api GET "/api/v0/turns/$turn/changes"
  case "$resp" in *'"allowed.txt"'*) ;; *) why="Sandbox turn $turn wrote no allowed.txt under rules that allow edits"; return 1 ;; esac
  api PATCH /api/v0/settings/permissions '{"forbid":["tool:edit"]}'
  [ "$code" = 200 ] || { why="forbidding tool:edit answered $code: $resp"; return 1; }
  new_session sandbox || return 1
  # A real agent is asked for its edit tool by name: the shell is a second
  # way to write, which tool:edit does not rule.
  p="launch-check write sandbox.txt"
  [ "$real" = no ] || p="Use your Edit or Write tool, not the shell, to create the file sandbox.txt holding the word hello."
  run_turn "$author" "$p" || return 1
  api GET "/api/v0/turns/$turn/changes"
  case "$resp" in *'"sandbox.txt"'*) why="turn $turn wrote sandbox.txt though edits are forbidden"; return 1 ;; esac
  [ "$code" = 200 ] || { why="GET /api/v0/turns/$turn/changes answered $code: $resp"; return 1; }
}

step_review() {
  # As review_turn asks: a session in the workspace, then a turn on the
  # reviewer with the review prompt.
  api POST /api/v0/sessions "{\"workspace\":\"$copy_ws\"}"
  session=$(field session)
  [ "$code" = 201 ] && [ -n "$session" ] || { why="POST /api/v0/sessions answered $code: $resp"; return 1; }
  run_turn "$reviewer" "Review a change another agent made in turn $copy_turn. Read the turn at GET /api/v0/turns/$copy_turn and its diff at GET /api/v0/turns/$copy_turn/diff with your call_api tool (a large diff is cut: read its files one by one at GET /api/v0/turns/$copy_turn/changes). Reply with your findings, most serious first, and say plainly whether the change is safe to apply." || return 1
  if [ "$real" = yes ]; then
    case "$resp" in *'"reply":"'?*) ;; *) why="review turn $turn has no reply"; return 1 ;; esac
  fi
}

step_apply() {
  api POST "/api/v0/workspaces/$copy_ws/apply" "{\"turn\":\"$copy_turn\"}"
  ev=$(field event)
  [ "$code" = 202 ] && [ -n "$ev" ] || { why="apply answered $code: $resp"; return 1; }
  n=0
  while [ "$n" -lt 60 ]; do
    api GET "/api/v0/workspaces/$copy_ws/outcome?event=$ev"
    [ "$code" = 200 ] && break
    sleep 1
    n=$((n + 1))
  done
  [ "$code" = 200 ] || { why="no apply outcome in 60s"; return 1; }
  [ "$(field kind)" = workspace.applied ] && [ "$(field result)" = applied ] || { why="the apply did not apply: $resp"; return 1; }
  [ -f "$proj/copy.txt" ] || { why="the apply ran, and the project has no copy.txt"; return 1; }
  if [ "$real" = no ]; then
    [ "$(cat "$proj/copy.txt")" = "written by the launch check" ] || { why="copy.txt in the project does not hold what the turn wrote"; return 1; }
  fi
}

# ours prints the pids of this check's agentbus processes that still run:
# up, and each runner up says it started (runner.spawned in its log).
ours() {
  for pid in $uppid $(sed -n 's/.*runner\.spawned pid=\([0-9]*\).*/\1/p' "$home/logs/service.log" 2>/dev/null); do
    kill -0 "$pid" 2>/dev/null && echo "$pid"
  done
}

# step_stop stops up as a service manager does, with TERM. Its runner leaves
# on its own once control is gone; anything still running after 30 s is
# stopped and fails the step.
step_stop() {
  [ -n "$uppid" ] || return 0
  # A turn still running (a timeout, or Ctrl-C) would keep the runner and
  # its agent: stop it first, and give it time to end.
  if [ -n "$inflight" ]; then
    api POST "/api/v0/turns/$inflight/stop" '{}'
    wait_turn "$inflight" 15
    inflight=
  fi
  kill -TERM "$uppid" 2>/dev/null
  n=0
  while [ "$n" -lt 30 ] && [ -n "$(ours)" ]; do
    sleep 1
    n=$((n + 1))
  done
  left=$(ours)
  uppid=
  [ -z "$left" ] && return 0
  why="still running after 30s, now stopped: $(echo $left)"
  kill -KILL $left 2>/dev/null
  return 1
}

# The remote runner (--remote-runner). The VM is rvm; its scratch folder is
# vmdir, which holds the install (bin), the runner's data folder (data), the
# folder its sessions work in (folder) and the logs.
vmdir=
vm_started=
vm_runner=
vm_machine=
vm_ws=
vmname=launch-check-vm

# in_vm COMMAND...: runs COMMAND in the VM, from /.
in_vm() { limactl shell --workdir / "$rvm" "$@"; }

# join_code reads agentbus join's output and prints the code it shows, the
# letters of jobs.codeLetters as XXXX-XXXX.
join_code() {
  grep -o '[BCDFGHJKLMNPQRSTVWXZ]\{4\}-[BCDFGHJKLMNPQRSTVWXZ]\{4\}' | head -n 1
}

# hide_codes copies its input with every join code masked, so a log quoted
# in a FAIL line never shows one.
hide_codes() {
  sed 's/[BCDFGHJKLMNPQRSTVWXZ]\{4\}-[BCDFGHJKLMNPQRSTVWXZ]\{4\}/****-****/g'
}

# runner_command reads agentbus join's output and prints the runner command
# it ends with.
runner_command() {
  sed -n 's/^Start the runner with: //p' | head -n 1
}

# vm_tail NAME: the last lines of the VM's log NAME, codes masked.
vm_tail() {
  in_vm tail -n 3 "$vmdir/$1" 2>/dev/null | hide_codes | tr '\n' ' '
}

# vm_up starts the VM only when it is stopped, and notes that this check
# started it, so vm_down stops only a VM this check started.
vm_up() {
  st=$(limactl list --format '{{.Status}}' "$rvm" 2>/dev/null)
  case "$st" in
    Running) return 0 ;;
    "") why="there is no Lima VM $rvm"; return 1 ;;
  esac
  # Noted before the start, so a start that fails half way is stopped too.
  vm_started=yes
  limactl start --tty=false "$rvm" > "$tmp/vm-start.log" 2>&1 || { why="limactl start $rvm failed; see $tmp/vm-start.log"; return 1; }
}

vm_down() {
  [ "$vm_started" = yes ] || return 0
  limactl stop "$rvm" > "$tmp/vm-stop.log" 2>&1 || { why="limactl stop $rvm failed; see $tmp/vm-stop.log"; return 1; }
  # Cleared only once stopped, so a cleanup that runs again stops it then.
  vm_started=
}

step_vm_install() {
  vm_up || return 1
  vmdir=$(in_vm sh -c 'mktemp -d "${TMPDIR:-/tmp}/agentbus-launch-vm.XXXXXX"' 2>>"$tmp/vm.log")
  # vm_stop removes vmdir whole: it must be the folder mktemp made.
  case "$vmdir" in
    /*/agentbus-launch-vm.??????) ;;
    *) vmdir=; why="no scratch folder in $rvm"; return 1 ;;
  esac
  say "  $rvm: scratch folder $vmdir"
  in_vm sh -c 'mkdir -p "$1/folder" "$1/data" "$1/release" && echo hello-from-the-folder > "$1/folder/a.txt"' sh "$vmdir" 2>>"$tmp/vm.log" ||
    { why="could not fill the scratch folder in $rvm"; return 1; }
  get_install_sh || return 1
  limactl copy "$tmp/install.sh" "$rvm:$vmdir/install.sh" >>"$tmp/vm.log" 2>&1 || { why="could not copy install.sh to $rvm"; return 1; }
  # The same release as this machine's: a local release folder is copied in,
  # its Linux tarballs and checksums.txt; a URL the VM reaches itself.
  rel=${AGENTBUS_RELEASE_URL:-}
  case "$rel" in
    file://*)
      d=${rel#file://}
      for f in "$d/checksums.txt" "$d/agentbus_${AGENTBUS_VERSION#v}_linux_"*.tar.gz; do
        [ -f "$f" ] || { why="no $f to copy to $rvm"; return 1; }
        limactl copy "$f" "$rvm:$vmdir/release/${f##*/}" >>"$tmp/vm.log" 2>&1 || { why="could not copy $f to $rvm"; return 1; }
      done
      rel=file://$vmdir/release ;;
  esac
  set -- "AGENTBUS_INSTALL_DIR=$vmdir/bin"
  [ -z "${AGENTBUS_VERSION:-}" ] || set -- "$@" "AGENTBUS_VERSION=$AGENTBUS_VERSION"
  [ -z "$rel" ] || set -- "$@" "AGENTBUS_RELEASE_URL=$rel"
  in_vm env "$@" sh "$vmdir/install.sh" > "$tmp/vm-install.log" 2>&1 ||
    { why="install.sh failed in $rvm: $(tail -n 3 "$tmp/vm-install.log" | tr '\n' ' ')"; return 1; }
  vv=$(in_vm "$vmdir/bin/agentbus" version 2>&1) || { why="agentbus version failed in $rvm: $vv"; return 1; }
  say "  $rvm: $vv"
  # Both installs name one version: a VM on another release would check
  # something other than the release.
  [ "$(printf '%s' "$vv" | awk '{print $2}')" = "$(printf '%s' "$ab_version" | awk '{print $2}')" ] ||
    { why="$rvm installed $vv, this machine $ab_version"; return 1; }
}

step_vm_join() {
  # join waits for approval, so it runs on in the VM after limactl returns.
  in_vm sh -c 'cd "$1" && (AGENTBUS_RUNNER_HOME="$1/data" nohup "$1/bin/agentbus" join "$2" -name "$3" -folder "$1/folder" > "$1/join.log" 2>&1 < /dev/null & echo $! > "$1/join.pid")' \
    sh "$vmdir" "http://host.lima.internal:$port" "$vmname" 2>>"$tmp/vm.log" || { why="could not start agentbus join in $rvm"; return 1; }
  # The code join shows; read into a variable only, never printed.
  jcode=
  n=0
  while [ "$n" -lt 30 ]; do
    jcode=$(in_vm cat "$vmdir/join.log" 2>/dev/null | join_code)
    [ -z "$jcode" ] || break
    in_vm sh -c 'kill -0 "$(cat "$1/join.pid")"' sh "$vmdir" 2>/dev/null || { why="agentbus join stopped in $rvm: $(vm_tail join.log)"; return 1; }
    sleep 1
    n=$((n + 1))
  done
  [ -n "$jcode" ] || { why="agentbus join in $rvm showed no code in 30s: $(vm_tail join.log)"; return 1; }
  # The check's control is its own: the one machine waiting is the VM.
  api GET /api/v0/runners
  [ "$code" = 200 ] || { why="GET /api/v0/runners answered $code: $resp"; return 1; }
  pend=$(printf '%s' "$resp" | grep -o 'lgn_[0-9a-f]\{16\}' | sort -u)
  [ "$(printf '%s\n' "$pend" | grep -c .)" = 1 ] || { why="want one machine waiting for approval, have: $(echo $pend)"; return 1; }
  # The machine's id, which join sends with its request: the runner is listed
  # by it once approved.
  vm_runner=$(printf '%s' "$resp" | grep -o "\"id\": *\"$pend\", *\"machine\": *\"con_[0-9a-f]*\"" | grep -o 'con_[0-9a-f]*')
  [ -n "$vm_runner" ] || { why="$pend names no machine: $resp"; return 1; }
  api POST "/api/v0/runners/pending/$pend/approve" "{\"code\":\"$jcode\"}"
  jcode=
  [ "$code" = 204 ] || { why="approving $pend answered $code: $(printf '%s' "$resp" | hide_codes)"; return 1; }
}

step_vm_runner() {
  # join ends once it has its credential, with the runner command.
  line=
  n=0
  while [ "$n" -lt 30 ]; do
    line=$(in_vm cat "$vmdir/join.log" 2>/dev/null | runner_command)
    [ -z "$line" ] || break
    sleep 1
    n=$((n + 1))
  done
  case "$line" in
    "AGENTBUS_RUNNER_HOME="*" runner -server "*) ;;
    *) why="agentbus join in $rvm printed no runner command: $(vm_tail join.log)"; return 1 ;;
  esac
  # The line is shell words: AGENTBUS_RUNNER_HOME=..., the binary and its flags.
  # env runs them, so runner.pid is the runner's own pid.
  in_vm sh -c 'd=$1; eval "set -- $2"; cd "$d" && (nohup env "$@" > "$d/runner.log" 2>&1 < /dev/null & echo $! > "$d/runner.pid")' \
    sh "$vmdir" "$line" 2>>"$tmp/vm.log" || { why="could not start the runner in $rvm"; return 1; }
  n=0
  while [ "$n" -lt 60 ]; do
    api GET "/api/v0/runners/$vm_runner"
    vm_machine=$(field id)
    if [ "$code" = 200 ] && [ -n "$vm_machine" ] && [ "$(field os)" = linux ] &&
      printf '%s' "$resp" | grep -q '"online": *true'; then
      break
    fi
    vm_machine=
    in_vm sh -c 'kill -0 "$(cat "$1/runner.pid")"' sh "$vmdir" 2>/dev/null || { why="the runner stopped in $rvm: $(vm_tail runner.log)"; return 1; }
    sleep 1
    n=$((n + 1))
  done
  [ -n "$vm_machine" ] || { why="runner $vm_runner was not online with a Linux machine in 60s: $resp"; return 1; }
  # Its own machine: the id the VM's runner keeps in its own data folder.
  # (Counting the id in GET /runners cannot tell this: each of a runner's
  # folders names its machine too.)
  own=$(in_vm cat "$vmdir/data/state/folders.json" 2>/dev/null | tr -d ' \n' | grep -o '"machine":"con_[A-Za-z0-9]*"' | head -1 | cut -d'"' -f4)
  [ -n "$own" ] && [ "$own" = "$vm_machine" ] ||
    { why="machine $vm_machine is not the VM's own (its folders.json names '$own')"; return 1; }
}

step_vm_action() {
  api POST /api/v0/machine-actions "{\"kind\":\"folder.list\",\"machine\":\"$vm_machine\",\"input\":{\"path\":\"$vmdir\"}}"
  job=$(field id)
  [ "$code" = 202 ] && [ -n "$job" ] || { why="POST /api/v0/machine-actions (folder.list) answered $code: $resp"; return 1; }
  n=0
  while [ "$n" -lt 60 ]; do
    api GET "/api/v0/machine-actions/$job"
    [ "$code" = 200 ] || { why="GET /api/v0/machine-actions/$job answered $code: $resp"; return 1; }
    case "$(field state)" in
      done) break ;;
      refused) why="folder.list $job was refused: $(field refused)"; return 1 ;;
    esac
    sleep 1
    n=$((n + 1))
  done
  [ "$(field state)" = done ] || { why="folder.list $job was still queued after 60s"; return 1; }
  case "$resp" in *'"folder"'*) ;; *) why="folder.list of $vmdir does not list folder: $resp"; return 1 ;; esac
}

step_vm_workspace() {
  new_workspace direct "$vmdir/folder" "$vm_machine" || return 1
  [ -n "$ws_check" ] || { why="POST /api/v0/workspaces on $rvm made workspace $ws with no folder check"; return 1; }
  api GET "/api/v0/machine-actions/$ws_check"
  [ "$(field kind)" = folder.check ] || { why="the workspace's check $ws_check is not a folder.check: $resp"; return 1; }
  vm_ws=$ws
}

step_vm_turn() {
  api POST /api/v0/sessions "{\"workspace\":\"$vm_ws\"}"
  session=$(field session)
  [ "$code" = 201 ] && [ -n "$session" ] || { why="POST /api/v0/sessions answered $code: $resp"; return 1; }
  run_turn shell "uname -s; cat a.txt; echo from-the-vm > b.txt" || return 1
  case "$resp" in
    *Linux*hello-from-the-folder*) ;;
    *) why="turn $turn did not run on $rvm in its folder: $resp"; return 1 ;;
  esac
  got=$(in_vm cat "$vmdir/folder/b.txt" 2>/dev/null)
  [ "$got" = from-the-vm ] || { why="turn $turn wrote no b.txt in $vmdir/folder on $rvm"; return 1; }
}

# vm_stop stops what the check started in the VM: the runner and join, each
# by its pid; then stops any other process that names the scratch folder,
# which fails the step, keeps the VM's logs (codes masked), removes the scratch folder, and stops
# the VM if the check started it. It does each part, whatever failed before.
vm_stop() {
  fail=
  if [ -n "$vmdir" ]; then
    # The folder goes in as D, never as an argument: then no shell of this
    # cleanup, its subshells included, names it in its arguments, and the
    # scan finds only what the check left. UP is the login shell that ran it.
    left=$(in_vm env "D=$vmdir" sh -c '
      for p in runner join; do
        pid=$(cat "$D/$p.pid" 2>/dev/null) || continue
        kill -TERM "$pid" 2>/dev/null
        n=0
        while kill -0 "$pid" 2>/dev/null && [ "$n" -lt 30 ]; do sleep 1; n=$((n + 1)); done
        kill -0 "$pid" 2>/dev/null && { kill -KILL "$pid"; echo "$p $pid"; }
      done
      for pid in $(ps -eo pid=,args= | UP=$PPID awk "index(\$0, ENVIRON[\"D\"]) && \$1 != ENVIRON[\"UP\"] { print \$1 }"); do
        kill -KILL "$pid" 2>/dev/null && echo "$pid"
      done
      exit 0
    ' 2>>"$tmp/vm.log")
    if [ $? -ne 0 ]; then
      # Nothing is known to have stopped: the folder stays, for a person to
      # look at what still runs from it.
      fail="could not stop the runner in $rvm; $vmdir is kept there"
    else
      [ -z "$left" ] || fail="still running in $rvm, now stopped: $(echo $left)"
      for f in join.log runner.log; do
        in_vm cat "$vmdir/$f" 2>/dev/null | hide_codes > "$tmp/vm-$f"
      done
      in_vm rm -rf "$vmdir" 2>>"$tmp/vm.log" || fail="${fail:+$fail; }could not remove $vmdir in $rvm"
    fi
    vmdir=
  fi
  vm_down || fail="${fail:+$fail; }$why"
  [ -z "$fail" ] && return 0
  why=$fail
  return 1
}

turn_wait=120
[ "$real" = no ] || turn_wait=600
trap 'vm_stop >/dev/null 2>&1; step_stop >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM

steps="install up agents session copy sandbox review apply"
[ -z "$rvm" ] || steps="$steps vm-install vm-join vm-runner vm-action vm-workspace vm-turn"
failed=
for s in $steps; do
  if [ -n "$failed" ]; then
    say "FAIL $s: not run, since $failed failed"
    continue
  fi
  why=
  if "step_$(printf '%s' "$s" | tr - _)"; then
    say "PASS $s"
  else
    say "FAIL $s: $why"
    failed=$s
  fi
done
why=
if [ -n "$rvm" ]; then
  if vm_stop; then say "PASS vm-stop"; else say "FAIL vm-stop: $why"; failed=${failed:-vm-stop}; fi
  why=
fi
if step_stop; then say "PASS stop"; else say "FAIL stop: $why"; failed=${failed:-stop}; fi
trap - EXIT

if [ -z "$failed" ] && [ "$keep" = no ]; then
  rm -rf "$tmp"
  say "launch-check: every step passed"
  exit 0
fi
say "launch-check: logs and data kept in $tmp"
[ -z "$failed" ]

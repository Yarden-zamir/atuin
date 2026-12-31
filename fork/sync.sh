#!/usr/bin/env bash
# Rebase the `yarden` branch of the fork onto upstream main, test it, push it, and install it.
# Exit codes: 0 done or already up to date, 1 rebase conflict (the rebase is aborted), 2 tests failed,
# 3 the daemon does not run the installed build, 4 the daemon's plist lacks a variable that
# `extra_headers_env` names, 5 atuin has not synced for a day.
set -euo pipefail

cd "$(dirname "$0")/.."
[ "$(git branch --show-current)" = yarden ] || { echo "not on the yarden branch" >&2; exit 1; }
[ -z "$(git status --porcelain)" ] || { echo "the yarden worktree has local changes" >&2; exit 1; }

# Tests and builds spawn git: keep the global hooks out of them. Git commands of this script
# keep the global config, because it holds the credential helper for the push.
nogit=(env GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1)
# Builds share the Mac with other agents: low priority and few parallel jobs.
gentle=(nice -n 15 env CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}" GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1)
# Install over the atuin that runs, so that one binary stays: ~/.cargo on one Mac, ~/.local on
# another.
install_root=$(dirname "$(dirname "$(command -v atuin || echo "$HOME/.cargo/bin/atuin")")")

# A daemon of another build refuses requests from this client (agents see "daemon and client
# builds differ"), so restart it on the installed binary. On macOS launchd runs it as an agent.
# Fail loudly when a daemon still runs another build.
ensure_daemon_build() {
  # The daemon reports the commit that it was built from. `atuin --version` can show an older
  # commit: its build script reruns only when the plugin sources change.
  local agent="gui/$(id -u)/sh.atuin.daemon" build status
  build=$(git rev-parse HEAD)
  # A daemon of another build answers "needs restart" and names this client's build too, as
  # `ours=`: only its `Build:` line counts.
  runs_build() { grep -Eq "^ *Build: +[^ ]*\+$build\$" <<<"$status"; }
  status=$(atuin daemon status 2>&1 || true)
  [[ "$status" != *"Daemon running"* ]] && return 0
  runs_build && return 0
  local launchd=
  if launchctl print "$agent" >/dev/null 2>&1; then
    launchd=1
    launchctl kickstart -k "$agent"
  else
    atuin daemon restart
  fi
  for i in $(seq 20); do
    status=$(atuin daemon status 2>&1 || true)
    runs_build && return 0
    # macOS can kill the first start after the binary was replaced ("Launch Constraint Violation"),
    # and launchd then leaves the agent stopped. The next start works. Without -k, this does nothing
    # to an agent that runs.
    if [ -n "$launchd" ] && [ $((i % 5)) = 0 ]; then launchctl kickstart "$agent" || true; fi
    sleep 1
  done
  echo "the daemon does not run the installed build $build:" >&2
  echo "$status" >&2
  exit 3
}

# Any client that finds the daemon stopped reinstalls its launchd agent with that client's
# environment. Before the fix in this fork, an agent's shell without the header variables dropped
# them, and every sync then hit the proxy's sign-in page. Names only: the values are secrets.
check_daemon_headers() {
  local plist="$HOME/Library/LaunchAgents/sh.atuin.daemon.plist" config missing=() name
  config="${ATUIN_CONFIG_DIR:-${XDG_CONFIG_HOME:-$HOME/.config}/atuin}/config.toml"
  [ -f "$plist" ] && [ -f "$config" ] || return 0
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    plutil -extract "EnvironmentVariables.$name" raw "$plist" >/dev/null 2>&1 || missing+=("$name")
  done < <(yq -p toml -oy '.extra_headers_env // {} | .[]' "$config")
  [ ${#missing[@]} -eq 0 ] && return 0
  echo "the daemon's plist lacks ${missing[*]}: run \`atuin daemon restart\` from a login shell" >&2
  exit 4
}

# A failing sync goes unnoticed otherwise: the daemon only logs it.
max_sync_age_hours=24
check_last_sync() {
  local meta last age
  meta=$(atuin info 2>/dev/null | sed -n "s/^meta db path: //p")
  [ -f "$meta" ] || { echo "atuin info names no meta database, so the last sync is unknown" >&2; exit 5; }
  last=$(sqlite3 -readonly "$meta" "select value from meta where key = 'last_sync_time'")
  [ -n "$last" ] || return 0
  age=$(sqlite3 -readonly "$meta" \
    "select cast((julianday('now') - julianday(value)) * 24 as integer) from meta where key = 'last_sync_time'")
  [ "$age" -lt "$max_sync_age_hours" ] && return 0
  echo "atuin has not synced since $last ($age hours); see ~/.atuin/logs or run \`atuin status\` from a login shell" >&2
  exit 5
}

# Keep the shared build folder bounded: the install needs no release output once it is done, and
# the debug output of other worktrees and old commits grows without limit.
max_target_kib=$((10 * 1024 * 1024))
trim_target() {
  local target
  target=$(cargo metadata --format-version 1 --no-deps | jq -r .target_directory)
  "${nogit[@]}" cargo clean --quiet --release
  if [ -d "$target" ] && [ "$(du -sk "$target" | cut -f1)" -gt "$max_target_kib" ]; then
    "${nogit[@]}" cargo clean --quiet
  fi
}

git fetch --quiet origin
git fetch --quiet fork
gh repo sync Yarden-zamir/atuin --branch main

before=$(git rev-parse HEAD)
if ! git rebase origin/main; then
  git rebase --abort
  echo "rebase conflict: resolve it in $(pwd), then run this script again" >&2
  exit 1
fi
# `atuin info` can show an old commit: build.rs reads it, but cargo does not run build.rs again
# for a new commit. So this script records what it installed.
stamp="${XDG_STATE_HOME:-$HOME/.local/state}/atuin-fork/installed"
installed=$(cat "$stamp" 2>/dev/null || true)
if [ "$(git rev-parse HEAD)" = "$before" ] && [ "$(git rev-parse HEAD)" = "$(git rev-parse fork/yarden 2>/dev/null)" ] \
  && [ "$installed" = "$(git rev-parse HEAD)" ]; then
  ensure_daemon_build
  trim_target
  check_daemon_headers
  check_last_sync
  echo "up to date: $(git log -1 --format='%h %s')"
  exit 0
fi

# Compile every test of the crates that the patches change, with all features: some test modules
# (continuation, each harness) compile only with them, and a new upstream test can call a function
# that a patch changed. Then run only the tests of the patches: the full suite runs in upstream CI,
# and some of its tests are flaky on this Mac.
crates=(-p atuin-common -p atuin-client -p atuin-server -p atuin-daemon)
"${gentle[@]}" cargo test --locked --quiet --all-features "${crates[@]}" --no-run || exit 2
"${gentle[@]}" cargo test --locked --quiet --all-features "${crates[@]}" -- \
  harnesstools::continuation extra_headers skip_stores upload_accepts header_variables reinstalling_keeps \
  ai_session::database::index session_capture::engine || exit 2

git push --quiet --force-with-lease fork yarden
"${gentle[@]}" cargo install --locked --quiet --force --root "$install_root" --path crates/atuin
mkdir -p "$(dirname "$stamp")" && git rev-parse HEAD > "$stamp"
ensure_daemon_build
trim_target
check_daemon_headers
check_last_sync
echo "installed: commit $(git log -1 --format='%h %s')"

#!/bin/bash -p
# install.sh <primary|standby> [--dry-run]
# Run as root on the mainnet indexer primary or passive standby, from a copy of
# deploy/priv/ taken from the reviewed main commit. Lets the CI deploy user
# (zecblock-deploy, created by the explorer's api-user/apply.sh --deploy-user)
# release the indexer through one sudo helper instead of a root login.
#
# Installs:
#   /usr/local/sbin/zecblock-indexer-deploy-priv   root 0755 (the helper)
#   /etc/zecblock/indexer-deploy.env               root 0644 (ROLE, REPO_URL)
#   /var/lib/zecblock-deploy/indexer-staging       zecblock-deploy 0700
#   /etc/sudoers.d/zecblock-indexer-deploy         root 0440 (that helper only; last)
# and adopts the unit's current release into the managed drop-in
# cipherscan-rust.service.d/zz-zecblock-release.conf with the same ExecStart:
# nothing is restarted and the unit's configuration (systemctl show, without
# runtime counters) must be identical before and after. Earlier drop-ins are
# moved to /root/cipherscan-rust/.deploy-releases/pre-priv-install-<time>/ only
# if they hold nothing but that ExecStart override; any other drop-in content
# makes the script refuse before changing anything.
#
# Every check runs before the first change. --dry-run runs only the checks.
# /etc/zecblock is created 0700 if absent and never re-moded (it holds the
# API's secrets). Idempotent. Never prints secrets.
set -euo pipefail
trap '' HUP PIPE
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
export LC_ALL=C
umask 077

usage() { echo "usage: install.sh <primary|standby> [--dry-run]" >&2; exit 64; }
[[ $# -ge 1 && $# -le 2 ]] || usage
role=$1
[[ "$role" == primary || "$role" == standby ]] || usage
dry_run=0
if [[ $# -eq 2 ]]; then
  [[ "$2" == --dry-run ]] || usage
  dry_run=1
fi

# --- fixed layout (tests replace these exact lines) ---------------------------
REQUIRE_EUID=0
OWNER_UID=0
HELPER=/usr/local/sbin/zecblock-indexer-deploy-priv
CONFIG_DIR=/etc/zecblock
SUDOERS=/etc/sudoers.d/zecblock-indexer-deploy
HOME_DIR=/var/lib/zecblock-deploy
CHECKOUT=/root/cipherscan-rust
DROPIN_DIR=/etc/systemd/system/cipherscan-rust.service.d
RELEASE_PREFIX=/root/cipherscan-rust-main-
ROOT_OWNER=(-o root -g root)
DEPLOY_OWNER=(-o zecblock-deploy -g zecblock-deploy)
# ------------------------------------------------------------------------------
[[ $EUID -eq $REQUIRE_EUID ]] || { echo "run as root" >&2; exit 1; }
here="$(cd "$(dirname "$0")" && pwd)"
DEPLOY_USER=zecblock-deploy
CONFIG=$CONFIG_DIR/indexer-deploy.env
REPO_URL=https://github.com/Kenbak/zecblock-rust.git
UNIT_NAME=cipherscan-rust.service
DROPIN=$DROPIN_DIR/zz-zecblock-release.conf
WRITER_LOCK_CMD='/usr/bin/flock -n /run/cipherscan-indexer.lock'
# Runtime state and counters that change on their own; everything else in
# `systemctl show` is configuration and must not change during adoption.
VOLATILE='^(.*Timestamp(Monotonic)?|MainPID|ControlPID|ExecMain[A-Za-z]*|InvocationID|NRestarts|StatusText|StatusErrno|Result|ReloadResult|CleanResult|Memory(Current|Peak|SwapCurrent|SwapPeak|ZSwapCurrent|Available)|CPUUsageNSec|TasksCurrent|IP(Ingress|Egress)(Bytes|Packets)|IO(Read|Write)(Bytes|Operations)|ActiveState|SubState|FreezerState|ConditionResult|AssertResult|DropInPaths|NeedDaemonReload|NFileDescriptorStore|ControlGroupId|RestartUSecNext)='

say() { printf 'install: %s\n' "$*"; }
fail() { printf 'install: refused: %s\n' "$*" >&2; exit 1; }

# Same text as render_dropin in zecblock-indexer-deploy-priv (a test keeps them equal).
render_dropin() {
  printf '# Managed by zecblock-indexer-deploy-priv. Release changes go through it.\n'
  printf '[Service]\nExecStart=\nExecStart=%s %s/cipherscan-indexer live\n' "$WRITER_LOCK_CMD" "$1"
}
effective_exec() {
  systemctl show -p ExecStart --value "$UNIT_NAME" | sed -n 's/.*argv\[\]=\(.*\) ; ignore_errors=.*/\1/p' | head -1
}
# Dependency and path lists have no meaningful order; sort their words so a
# reload that reorders them is not reported as a change. Exec* keep their order.
LIST_KEYS='Names Requires Requisite Wants BindsTo PartOf Upholds RequiredBy RequisiteOf WantedBy BoundBy UpheldBy ConsistsOf Conflicts ConflictedBy Before After OnSuccess OnSuccessOf OnFailure OnFailureOf Triggers TriggeredBy PropagatesReloadTo ReloadPropagatedFrom PropagatesStopTo StopPropagatedFrom JoinsNamespaceOf Documentation RequiresMountsFor WantsMountsFor ReadWritePaths ReadOnlyPaths InaccessiblePaths ExecPaths NoExecPaths Environment SupplementaryGroups'
unit_config() {
  systemctl show --no-pager "$UNIT_NAME" | grep -Ev "$VOLATILE" | sed -E 's/ ; start_time=\[.*$//' \
    | awk -v keys="$LIST_KEYS" '
        BEGIN { n = split(keys, k, " "); for (i = 1; i <= n; i++) list[k[i]] = 1 }
        {
          key = $0; sub(/=.*/, "", key); value = substr($0, length(key) + 2)
          if (key in list) {
            m = split(value, w, " ")
            for (i = 2; i <= m; i++) { x = w[i]; j = i - 1; while (j > 0 && w[j] > x) { w[j + 1] = w[j]; j-- } w[j + 1] = x }
            value = ""; for (i = 1; i <= m; i++) value = value (i > 1 ? " " : "") w[i]
          }
          print key "=" value
        }'
}
owner_mode() { stat -c '%u %a' -- "$1" 2>/dev/null || stat -f '%u %Lp' -- "$1"; }
require_root_owned() {
  local uid mode
  [[ -e "$1" && ! -L "$1" ]] || fail "$1 is missing or a symlink"
  read -r uid mode < <(owner_mode "$1")
  [[ "$uid" == "$OWNER_UID" ]] || fail "$1 is not owned by root"
  (( (8#$mode & 8#022) == 0 )) || fail "$1 is group- or world-writable"
}
# A legacy release drop-in may hold only comments, blank lines, [Service],
# the ExecStart= reset and the one ExecStart the unit runs now.
legacy_release_dropin() {
  local line
  while IFS= read -r line || [[ -n "$line" ]]; do
    case "$line" in
      ''|'#'*|';'*|'[Service]'|'ExecStart='|"ExecStart=$2") ;;
      *) return 1 ;;
    esac
  done < "$1"
}

tmpdir=$(mktemp -d)
# Keep the failing status: bash 3.2 otherwise exits with the trap's own status.
cleanup_tmp() { local rc=$?; rm -rf -- "$tmpdir"; exit "$rc"; }
trap cleanup_tmp EXIT

# --- 1. Checks (no changes) -----------------------------------------------------
id "$DEPLOY_USER" >/dev/null 2>&1 || fail "no $DEPLOY_USER user (run the explorer's api-user/apply.sh --deploy-user first)"
[[ "$(getent passwd "$DEPLOY_USER" | cut -d: -f6)" == "$HOME_DIR" ]] || fail "$DEPLOY_USER home is not $HOME_DIR"
recovery=$(sudo -u postgres psql -qtAX -c 'SELECT pg_is_in_recovery()')
if [[ "$role" == primary ]]; then
  [[ "$recovery" == f ]] || fail "PostgreSQL here is not a primary"
else
  [[ "$recovery" == t ]] || fail "PostgreSQL here is not a standby"
  [[ "$(systemctl is-enabled "$UNIT_NAME" || true)" == disabled ]] || fail "standby $UNIT_NAME must be disabled"
  [[ "$(systemctl is-active "$UNIT_NAME" || true)" == inactive ]] || fail "standby $UNIT_NAME must be inactive"
fi
for path in "$CHECKOUT" "$CHECKOUT/.git" "$CHECKOUT/deploy" "$CHECKOUT/schema"; do
  require_root_owned "$path"
done
read -r env_uid env_mode < <(owner_mode "$CHECKOUT/.env")
[[ ! -L "$CHECKOUT/.env" && "$env_uid" == "$OWNER_UID" && "$env_mode" == 600 ]] || fail "$CHECKOUT/.env must be root 0600"
if [[ -e "$CONFIG_DIR" ]]; then
  require_root_owned "$CONFIG_DIR"
  [[ -d "$CONFIG_DIR" ]] || fail "$CONFIG_DIR is not a directory"
fi
bash -n "$here/zecblock-indexer-deploy-priv"
helper_sha=$(sha256sum "$here/zecblock-indexer-deploy-priv" | cut -d' ' -f1)
say "helper sha256 $helper_sha"

printf 'ROLE=%s\nREPO_URL=%s\n' "$role" "$REPO_URL" > "$tmpdir/config"
printf '%s ALL=(root) NOPASSWD: %s\n' "$DEPLOY_USER" "$HELPER" > "$tmpdir/sudoers"
visudo -cf "$tmpdir/sudoers" >/dev/null || fail "sudoers entry does not parse"

before=$(effective_exec)
config_before=$(unit_config)
[[ -n "$before" && -n "$config_before" ]] || fail "cannot read $UNIT_NAME"
to_move=()
if [[ -f "$DROPIN" ]]; then
  [[ "$(cat "$DROPIN")" == "$(render_dropin "$(printf '%s\n' "$before" | sed -n "s|^$WRITER_LOCK_CMD \\(.*\\)/cipherscan-indexer live\$|\\1|p")")" ]] \
    || fail "$DROPIN exists but does not match what the unit runs"
  say "managed drop-in already present"
  adopt=0
else
  adopt=1
  dir=$(printf '%s\n' "$before" | sed -n "s|^$WRITER_LOCK_CMD \\(${RELEASE_PREFIX}[0-9a-f]\\{7,40\\}\\)/cipherscan-indexer live\$|\\1|p")
  [[ -n "$dir" ]] || fail "$UNIT_NAME does not run a ${RELEASE_PREFIX}<sha> release; adopt it by hand"
  [[ -d "$dir" && ! -L "$dir" && -x "$dir/cipherscan-indexer" ]] || fail "$dir/cipherscan-indexer is missing"
  for f in "$DROPIN_DIR"/*.conf; do
    [[ -e "$f" ]] || continue
    [[ -f "$f" && ! -L "$f" ]] || fail "$f is not a regular file"
    if grep -q '^ExecStart=' "$f"; then
      legacy_release_dropin "$f" "$before" \
        || fail "$(basename "$f") sets more than the release ExecStart; move its other settings first"
      to_move+=("$f")
    fi
  done
  render_dropin "$dir" > "$tmpdir/dropin"
fi

if [[ $dry_run == 1 ]]; then
  say "dry run: checks passed; would install $HELPER, $CONFIG, $HOME_DIR/indexer-staging, $SUDOERS"
  if [[ $adopt == 1 ]]; then
    say "dry run: would write $DROPIN for $dir and move: ${to_move[*]:-nothing}"
  fi
  say "dry run: nothing changed (ExecStart: $before)"
  exit 0
fi

# --- 2. Changes ------------------------------------------------------------------
install -m 0755 ${ROOT_OWNER[@]+"${ROOT_OWNER[@]}"} "$here/zecblock-indexer-deploy-priv" "$HELPER"
if [[ ! -e "$CONFIG_DIR" ]]; then
  install -d -m 0700 ${ROOT_OWNER[@]+"${ROOT_OWNER[@]}"} "$CONFIG_DIR"
fi
install -m 0644 ${ROOT_OWNER[@]+"${ROOT_OWNER[@]}"} "$tmpdir/config" "$CONFIG"
install -d -m 0700 ${DEPLOY_OWNER[@]+"${DEPLOY_OWNER[@]}"} "$HOME_DIR/indexer-staging"

if [[ $adopt == 1 ]]; then
  backup="$CHECKOUT/.deploy-releases/pre-priv-install-$(date -u +%Y%m%dT%H%M%SZ)"
  moved=()
  revert() {
    local f
    for f in ${moved[@]+"${moved[@]}"}; do mv -f "$backup/$(basename "$f")" "$f"; done
    rm -f "$DROPIN"
    systemctl daemon-reload
    echo "install: adoption reverted; $UNIT_NAME is as before" >&2
  }
  verify_unchanged() {
    local config_now
    config_now=$(unit_config)
    [[ "$(effective_exec)" == "$before" && "$config_now" == "$config_before" ]] && return 0
    echo "install: $UNIT_NAME configuration differs (< before, > after):" >&2
    diff <(printf '%s\n' "$config_before") <(printf '%s\n' "$config_now") >&2 || true
    revert
    fail "$UNIT_NAME configuration changed during adoption"
  }
  # The managed drop-in sorts last and repeats the running ExecStart, so it
  # changes nothing on its own; verify that before moving anything.
  install -m 0644 ${ROOT_OWNER[@]+"${ROOT_OWNER[@]}"} "$tmpdir/dropin" "$DROPIN"
  systemctl daemon-reload
  verify_unchanged
  if [[ ${#to_move[@]} -gt 0 ]]; then
    install -d -m 0700 "$backup"
    for f in "${to_move[@]}"; do
      mv "$f" "$backup/"
      moved+=("$f")
      say "moved $(basename "$f") to $backup/"
    done
    systemctl daemon-reload
    verify_unchanged
  fi
  say "adopted $dir into $DROPIN"
fi

# The sudo grant goes in last, once everything it reaches is in place.
install -m 0440 ${ROOT_OWNER[@]+"${ROOT_OWNER[@]}"} "$tmpdir/sudoers" "$SUDOERS"
visudo -c >/dev/null || { rm -f "$SUDOERS"; fail "sudoers no longer parses; grant removed"; }

# --- 3. End-to-end: the deploy user reaches the helper, and check passes. ----------
if ! runuser -u "$DEPLOY_USER" -- sudo -n "$HELPER" check 0-0 "$(printf '0%.0s' {1..40})" "$role"; then
  echo "install: the final check as $DEPLOY_USER failed. Everything is installed, including the" >&2
  echo "install: sudo grant $SUDOERS. Fix the reported problem and re-run, or remove the grant:" >&2
  echo "install:   rm -f $SUDOERS" >&2
  exit 1
fi
say "done: $DEPLOY_USER can run $HELPER; check passed for $role (ExecStart unchanged: $before)"

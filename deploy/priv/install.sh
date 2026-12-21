#!/bin/bash
# install.sh <primary|standby> [--dry-run]
# Run as root on the mainnet indexer primary or passive standby, from a copy of
# deploy/priv/ taken from the reviewed main commit. Lets the CI deploy user
# (zecblock-deploy, created by the explorer's api-user/apply.sh --deploy-user)
# release the indexer through one sudo helper instead of a root login.
#
# Installs:
#   /usr/local/sbin/zecblock-indexer-deploy-priv   root 0755 (the helper)
#   /etc/zecblock/indexer-deploy.env               root 0644 (ROLE, REPO_URL)
#   /etc/sudoers.d/zecblock-indexer-deploy         root 0440 (that helper only)
#   /var/lib/zecblock-deploy/indexer-staging       zecblock-deploy 0700
# and adopts the unit's current release into the managed drop-in
# cipherscan-rust.service.d/zz-zecblock-release.conf: the same ExecStart, so the
# running indexer is not restarted and keeps the same build. Earlier drop-ins
# that set ExecStart move to /root/cipherscan-rust/.deploy-releases/pre-priv-install-<time>/.
# Idempotent. Never prints secrets.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
role="${1:-}"
dry_run=0; [[ "${2:-}" == --dry-run ]] && dry_run=1
[[ "$role" == primary || "$role" == standby ]] || { echo "usage: install.sh <primary|standby> [--dry-run]" >&2; exit 64; }
[[ $EUID -eq 0 ]] || { echo "run as root" >&2; exit 1; }
here="$(cd "$(dirname "$0")" && pwd)"

DEPLOY_USER=zecblock-deploy
HOME_DIR=/var/lib/zecblock-deploy
HELPER=/usr/local/sbin/zecblock-indexer-deploy-priv
CONFIG=/etc/zecblock/indexer-deploy.env
SUDOERS=/etc/sudoers.d/zecblock-indexer-deploy
REPO_URL=https://github.com/Kenbak/zecblock-rust.git
UNIT_NAME=cipherscan-rust.service
DROPIN_DIR=/etc/systemd/system/$UNIT_NAME.d
DROPIN=$DROPIN_DIR/zz-zecblock-release.conf
RELEASE_PREFIX=/root/cipherscan-rust-main-
WRITER_LOCK_CMD='/usr/bin/flock -n /run/cipherscan-indexer.lock'
say() { printf 'install: %s\n' "$*"; }
run() { if [[ $dry_run == 1 ]]; then say "would run: $*"; else "$@"; fi; }

# Same text as render_dropin in zecblock-indexer-deploy-priv (a test keeps them equal).
render_dropin() {
  printf '# Managed by zecblock-indexer-deploy-priv. Release changes go through it.\n'
  printf '[Service]\nExecStart=\nExecStart=%s %s/cipherscan-indexer live\n' "$WRITER_LOCK_CMD" "$1"
}
effective_exec() {
  systemctl show -p ExecStart --value "$UNIT_NAME" | sed -n 's/.*argv\[\]=\(.*\) ; ignore_errors=.*/\1/p' | head -1
}

# 1. Preconditions: the deploy user exists with the expected home, and this
# host's database and unit state match the role.
id "$DEPLOY_USER" >/dev/null 2>&1 || { echo "no $DEPLOY_USER user (run the explorer's api-user/apply.sh --deploy-user first)" >&2; exit 1; }
[[ "$(getent passwd "$DEPLOY_USER" | cut -d: -f6)" == "$HOME_DIR" ]] || { echo "$DEPLOY_USER home is not $HOME_DIR" >&2; exit 1; }
recovery=$(sudo -u postgres psql -qtAX -c 'SELECT pg_is_in_recovery()')
if [[ "$role" == primary ]]; then
  [[ "$recovery" == f ]] || { echo "PostgreSQL here is not a primary" >&2; exit 1; }
else
  [[ "$recovery" == t ]] || { echo "PostgreSQL here is not a standby" >&2; exit 1; }
  [[ "$(systemctl is-enabled "$UNIT_NAME" || true)" == disabled ]] || { echo "standby $UNIT_NAME must be disabled" >&2; exit 1; }
fi
bash -n "$here/zecblock-indexer-deploy-priv"

# 2. Helper, configuration, sudo grant, staging directory.
run install -m 0755 -o root -g root "$here/zecblock-indexer-deploy-priv" "$HELPER"
say "helper sha256 $(sha256sum "$here/zecblock-indexer-deploy-priv" | cut -d' ' -f1)"
tmp=$(mktemp); trap 'rm -f "$tmp"' EXIT
printf 'ROLE=%s\nREPO_URL=%s\n' "$role" "$REPO_URL" > "$tmp"
run install -d -m 0755 -o root -g root /etc/zecblock
run install -m 0644 -o root -g root "$tmp" "$CONFIG"
printf '%s ALL=(root) NOPASSWD: %s\n' "$DEPLOY_USER" "$HELPER" > "$tmp"
visudo -cf "$tmp" >/dev/null
run install -m 0440 -o root -g root "$tmp" "$SUDOERS"
run install -d -m 0700 -o "$DEPLOY_USER" -g "$DEPLOY_USER" "$HOME_DIR/indexer-staging"

# 3. Adopt the current release into the managed drop-in without changing it.
before=$(effective_exec)
if [[ -f "$DROPIN" ]]; then
  say "managed drop-in already present"
else
  dir=$(printf '%s\n' "$before" | sed -n "s|^$WRITER_LOCK_CMD \\(${RELEASE_PREFIX}[0-9a-f]\\{7,40\\}\\)/cipherscan-indexer live\$|\\1|p")
  [[ -n "$dir" ]] || { echo "$UNIT_NAME does not run a ${RELEASE_PREFIX}<sha> release; adopt it by hand" >&2; exit 1; }
  [[ -d "$dir" && ! -L "$dir" && -x "$dir/cipherscan-indexer" ]] || { echo "$dir/cipherscan-indexer is missing" >&2; exit 1; }
  backup="/root/cipherscan-rust/.deploy-releases/pre-priv-install-$(date -u +%Y%m%dT%H%M%SZ)"
  run install -d -m 0700 "$backup"
  for f in "$DROPIN_DIR"/*.conf; do
    [[ -e "$f" ]] || continue
    if grep -q '^ExecStart' "$f"; then run mv "$f" "$backup/"; say "moved $(basename "$f") to $backup/"; fi
  done
  render_dropin "$dir" > "$tmp"
  run install -d -m 0755 "$DROPIN_DIR"
  run install -m 0644 -o root -g root "$tmp" "$DROPIN"
  run systemctl daemon-reload
  if [[ $dry_run == 0 ]]; then
    [[ "$(effective_exec)" == "$before" ]] || { echo "ExecStart changed after adoption; restore from $backup" >&2; exit 1; }
  fi
  say "adopted $dir into $DROPIN"
fi

# 4. End-to-end: the deploy user reaches only the helper, and check passes.
if [[ $dry_run == 0 ]]; then
  runuser -u "$DEPLOY_USER" -- sudo -n "$HELPER" check 0-0 "$(printf '0%.0s' {1..40})" "$role"
  runuser -u "$DEPLOY_USER" -- sudo -n -l "$HELPER" >/dev/null
  say "done: $DEPLOY_USER can run $HELPER; check passed for $role (ExecStart unchanged: $before)"
else
  say "dry run: nothing changed (ExecStart: $before)"
fi

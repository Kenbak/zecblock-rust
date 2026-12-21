#!/bin/bash
# Let the Deploy workflow put released builds on this host's collectors.
# Run once per host as root, from a directory holding this script,
# zecblock-collectors-deploy-priv and deploy-indexer-artifact.py:
#   install-collectors.sh [--deploy-key <public key file>] [--dry-run]
# --deploy-key is needed only where the zecblock-deploy user does not exist yet.
# Nothing is restarted. Safe to run again.
set -euo pipefail
umask 077

DEPLOY_USER=zecblock-deploy
DEPLOY_HOME=/var/lib/zecblock-deploy
HELPER=/usr/local/sbin/zecblock-collectors-deploy-priv
TOOL_DIR=/usr/local/lib/zecblock
SUDOERS=/etc/sudoers.d/zecblock-collectors-deploy

die() { echo "install-collectors: $*" >&2; exit 1; }
key_file='' dry_run=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --deploy-key) [[ $# -ge 2 ]] || die '--deploy-key needs a file'; key_file=$2; shift 2 ;;
    --dry-run) dry_run=1; shift ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ $EUID -eq 0 ]] || die 'run as root'
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
for file in zecblock-collectors-deploy-priv deploy-indexer-artifact.py; do
  [[ -f "$here/$file" ]] || die "missing $here/$file"
done
for command in sudo visudo runuser python3 logger timeout; do
  command -v "$command" >/dev/null || die "$command is not installed"
done
bash -n "$here/zecblock-collectors-deploy-priv"

create_user=0
if id -u "$DEPLOY_USER" >/dev/null 2>&1; then
  [[ $(getent passwd "$DEPLOY_USER" | cut -d: -f6) == "$DEPLOY_HOME" ]] || die "$DEPLOY_USER has another home"
  [[ -z "$key_file" ]] || die "$DEPLOY_USER already exists; its key is left alone, drop --deploy-key"
else
  create_user=1
  [[ -f "$key_file" ]] || die "$DEPLOY_USER does not exist: pass --deploy-key <public key file>"
  [[ $(wc -l < "$key_file") -le 1 ]] || die 'the deploy key file must hold one public key'
  key=$(cat "$key_file")
  [[ "$key" =~ ^ssh-ed25519\ [A-Za-z0-9+/=]+(\ [A-Za-z0-9@._-]+)?$ ]] || die 'expected one bare ssh-ed25519 public key'
fi
sudoers_tmp=$(mktemp)
trap 'rm -f "$sudoers_tmp"' EXIT
printf '%s ALL=(root) NOPASSWD: %s\n' "$DEPLOY_USER" "$HELPER" > "$sudoers_tmp"
visudo -cf "$sudoers_tmp" >/dev/null || die 'sudoers line rejected'
echo "checks passed (create $DEPLOY_USER: $create_user)"
[[ $dry_run -eq 0 ]] || { echo 'dry run: nothing changed'; exit 0; }

if [[ $create_user -eq 1 ]]; then
  useradd --system --user-group --home-dir "$DEPLOY_HOME" --shell /bin/bash "$DEPLOY_USER"
  install -d -m 0750 -o "$DEPLOY_USER" -g "$DEPLOY_USER" "$DEPLOY_HOME"
  # Root-owned, so the deploy user cannot add keys for itself.
  install -d -m 0755 -o root -g root "$DEPLOY_HOME/.ssh"
  printf 'restrict %s\n' "$key" > "$DEPLOY_HOME/.ssh/authorized_keys"
  chown root:root "$DEPLOY_HOME/.ssh/authorized_keys"
  chmod 0644 "$DEPLOY_HOME/.ssh/authorized_keys"
fi
install -d -m 0755 -o root -g root "$TOOL_DIR"
install -m 0755 -o root -g root "$here/deploy-indexer-artifact.py" "$TOOL_DIR/deploy-indexer-artifact.py"
install -m 0755 -o root -g root "$here/zecblock-collectors-deploy-priv" "$HELPER"
# The grant comes last, once everything it reaches is in place.
install -m 0440 -o root -g root "$sudoers_tmp" "$SUDOERS"
runuser -u "$DEPLOY_USER" -- sudo -n "$HELPER" clean 0-0 || die "check failed; remove $SUDOERS to undo the grant"
sha256sum "$HELPER" "$TOOL_DIR/deploy-indexer-artifact.py"
echo installed

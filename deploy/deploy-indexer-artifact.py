#!/usr/bin/env python3
"""Install one verified cipherscan-indexer build for every unit on this host that runs it.

Run as root on one host at a time. 2026-12-17: NU8 activated while the orphan
collectors still ran a pre-NU8 build because only the live indexer had been
redeployed. This script finds every loaded cipherscan-* systemd unit whose
ExecStart runs a file named cipherscan-indexer (also through a wrapper such as
`flock`), then for each distinct binary path under /opt/cipherscan-*:

  1. keeps the current file as <path>.before-<old sha256[:12]>,
  2. writes the new build to a temporary file in the same directory, chmod 755,
     and renames it over the old one (atomic),
  3. restarts the units that run it (inactive units are left stopped) and
     checks each one is active and stays up.

The live indexer (cipherscan-rust.service, a versioned /root/cipherscan-rust-main-*
directory) is deployed separately and never written here: the summary only says
whether its build matches. Any unit whose binary lies outside /opt/cipherscan-
and /root/cipherscan-rust-main- makes the script refuse before changing anything.

Idempotent: paths that already hold the build are not rewritten, and their
units are restarted only when the running process still uses an older file.
Reads no environment files and prints no secrets.

Usage:
  deploy-indexer-artifact.py --artifact /path/cipherscan-indexer --sha256 <64 hex> [--dry-run]
"""
import argparse
import fcntl
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

INDEXER_BINARY = 'cipherscan-indexer'
INDEXER_UNIT_GLOB = 'cipherscan-*'
INSTALL_PREFIX = '/opt/cipherscan-'
LIVE_PREFIX = '/root/cipherscan-rust-main-'
LOCK_FILE = '/run/deploy-indexer-artifact.lock'
UNIT_NAME = re.compile(r'^[A-Za-z0-9@._:-]{1,128}\.service$')
SUBCOMMAND = re.compile(r'^[a-z][a-z0-9-]{0,39}$')
EXEC_ARGV = re.compile(r'argv\[\]=(.*?) ; ignore_errors=')
SHA256 = re.compile(r'^[0-9a-f]{64}$')


class Refused(Exception):
    pass


# --- pure helpers (kept in step with zecblock-host-textfile.py) -------------

def parse_list_units(text):
    """[(unit, load, active, sub)] from `systemctl list-units --plain --no-legend`."""
    units = []
    for line in text.splitlines():
        words = line.split()
        while words and words[0] in ('●', '*', '○'):
            words = words[1:]
        if len(words) < 4 or not UNIT_NAME.match(words[0]):
            continue
        units.append(tuple(words[:4]))
    return units


def parse_show(text):
    """Blocks of `systemctl show -p ... unit...` as [{key: [values]}]."""
    blocks, current = [], {}
    for line in text.splitlines():
        if not line.strip():
            if current:
                blocks.append(current)
                current = {}
            continue
        key, sep, value = line.partition('=')
        if sep:
            current.setdefault(key, []).append(value)
    if current:
        blocks.append(current)
    return blocks


def exec_argvs(values):
    out = []
    for value in values:
        for argv in EXEC_ARGV.findall(value):
            if argv.strip():
                out.append(argv.split())
    return out


def indexer_invocation(argv):
    """(binary path, subcommand) when argv runs cipherscan-indexer, also through a wrapper."""
    for i, word in enumerate(argv):
        if word.startswith('/') and os.path.basename(word) == INDEXER_BINARY:
            sub = next((w for w in argv[i + 1:] if not w.startswith('-')), '')
            return word, sub if SUBCOMMAND.match(sub) else 'unknown'
    return None


def classify(path):
    """'install' (this script owns it), 'live' (deployed separately) or 'refuse'."""
    norm = os.path.normpath(path)
    if norm != path or '/../' in path:
        return 'refuse'
    if path.startswith(INSTALL_PREFIX) and os.path.basename(path) == INDEXER_BINARY:
        return 'install'
    if path.startswith(LIVE_PREFIX):
        return 'live'
    return 'refuse'


def plan(units, current_sha, target_sha):
    """Group discovered units by binary path and decide what happens to each.

    units: [{unit, active, path, command}]; current_sha: {path: sha or None}.
    Returns (paths, refusals) where paths is
    [{path, kind, old, write, units:[...]}] in a stable order.
    """
    by_path = {}
    refusals = []
    for u in units:
        kind = classify(u['path'])
        if kind == 'refuse':
            refusals.append(f"{u['unit']}: binary {u['path']} is outside {INSTALL_PREFIX}* and {LIVE_PREFIX}*")
            continue
        entry = by_path.setdefault(u['path'], {'path': u['path'], 'kind': kind,
                                                'old': current_sha.get(u['path']), 'units': []})
        entry['units'].append(u)
    paths = []
    for path in sorted(by_path):
        entry = by_path[path]
        entry['write'] = entry['kind'] == 'install' and entry['old'] != target_sha
        paths.append(entry)
    return paths, refusals


def short(sha):
    return sha[:12] if sha else 'missing'


def backup_path(path, old_sha):
    return f'{path}.before-{short(old_sha)}'


# --- host side --------------------------------------------------------------

def run(cmd, check=False, timeout=30):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=check)


def file_sha256(path):
    digest = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def discover(runner=run):
    res = runner(['systemctl', 'list-units', '--all', '--plain', '--no-legend', '--no-pager',
                  '--type=service', INDEXER_UNIT_GLOB])
    if res.returncode != 0:
        raise Refused('systemctl list-units failed')
    listed = [(u, active) for u, load, active, _ in parse_list_units(res.stdout) if load == 'loaded']
    if not listed:
        return []
    res = runner(['systemctl', 'show', '--no-pager', '-p', 'Id', '-p', 'ExecStart', *[u for u, _ in listed]])
    if res.returncode != 0:
        raise Refused('systemctl show failed')
    blocks = {b.get('Id', [''])[0]: b for b in parse_show(res.stdout)}
    found = []
    for unit, active in listed:
        for argv in exec_argvs(blocks.get(unit, {}).get('ExecStart', [])):
            hit = indexer_invocation(argv)
            if hit:
                found.append({'unit': unit, 'active': active, 'path': hit[0], 'command': hit[1]})
                break
    return found


def unit_state(unit):
    res = run(['systemctl', 'show', '--no-pager', '-p', 'ActiveState', '-p', 'SubState',
               '-p', 'NRestarts', '-p', 'MainPID', unit])
    state = {}
    for line in res.stdout.splitlines():
        key, _, value = line.partition('=')
        state[key] = value
    return state


def process_uses_file(pid, path):
    """True/False when /proc/<pid>/exe is (not) the file now at path; None if unknown."""
    try:
        if not pid or int(pid) <= 0:
            return None
        exe = os.stat(f'/proc/{int(pid)}/exe')
        cur = os.stat(path)
        return (exe.st_dev, exe.st_ino) == (cur.st_dev, cur.st_ino)
    except (OSError, ValueError):
        return None


def install_file(artifact, path, old_sha, target_sha):
    """Backup the current file, then atomically replace it. Returns the backup path."""
    directory = os.path.dirname(path)
    backup = None
    if old_sha:
        backup = backup_path(path, old_sha)
        if not os.path.exists(backup):
            shutil.copy2(path, backup, follow_symlinks=False)
    fd, tmp = tempfile.mkstemp(prefix='.' + INDEXER_BINARY + '.', dir=directory)
    try:
        with os.fdopen(fd, 'wb') as out, open(artifact, 'rb') as src:
            shutil.copyfileobj(src, out, 1024 * 1024)
            out.flush()
            os.fsync(out.fileno())
        os.chmod(tmp, 0o755)
        if os.geteuid() == 0:
            os.chown(tmp, 0, 0)
        if file_sha256(tmp) != target_sha:
            raise RuntimeError(f'{tmp}: written file does not match the expected SHA-256')
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise
    dfd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    return backup


def restart_and_verify(units, settle):
    """Restart units; return {unit: (ok, detail)} after they have had `settle` seconds."""
    # An explicit restart resets systemd's NRestarts to 0, so any automatic
    # restart (a crash loop) since ours shows as a non-zero count. Comparing with
    # the count before reported a healthy unit that had crashed in the past as
    # failed (testnet collector, 2026-12-17).
    for unit in units:
        run(['systemctl', 'restart', '--no-block', unit])
    time.sleep(settle)
    results = {}
    for unit in units:
        s = unit_state(unit)
        ok = s.get('ActiveState') == 'active' and s.get('SubState') == 'running' \
            and s.get('NRestarts', '0') == '0'
        results[unit] = (ok, f"{s.get('ActiveState', '?')}/{s.get('SubState', '?')}")
    return results


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--artifact', required=True, help='verified cipherscan-indexer build to install')
    ap.add_argument('--sha256', required=True, help='expected SHA-256 of the artifact (64 hex)')
    ap.add_argument('--dry-run', action='store_true', help='list what would change and exit')
    ap.add_argument('--settle', type=int, default=20, help='seconds to wait before checking restarted units')
    args = ap.parse_args(argv)

    target = args.sha256.strip().lower()
    if not SHA256.match(target):
        print('refused: --sha256 must be 64 hex characters', file=sys.stderr)
        return 2
    if not os.path.isfile(args.artifact):
        print(f'refused: {args.artifact} is not a file', file=sys.stderr)
        return 2
    with open(args.artifact, 'rb') as f:
        if f.read(4) != b'\x7fELF':
            print(f'refused: {args.artifact} is not an ELF executable', file=sys.stderr)
            return 2
    actual = file_sha256(args.artifact)
    if actual != target:
        print(f'refused: artifact SHA-256 is {short(actual)}, expected {short(target)}', file=sys.stderr)
        return 2
    if not args.dry_run and os.geteuid() != 0:
        print('refused: run as root (or use --dry-run)', file=sys.stderr)
        return 2

    lock = None
    if not args.dry_run:
        lock = open(LOCK_FILE, 'w')
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print('refused: another deploy-indexer-artifact run holds the lock', file=sys.stderr)
            return 2

    try:
        units = discover()
    except (Refused, OSError, subprocess.SubprocessError) as e:
        print(f'refused: cannot list units: {e}', file=sys.stderr)
        return 2
    if not units:
        print('no loaded cipherscan-* unit runs cipherscan-indexer on this host; nothing to do')
        return 0

    current = {}
    for u in units:
        if u['path'] in current:
            continue
        if classify(u['path']) == 'install' and os.path.realpath(u['path']) != u['path']:
            print(f"refused: {u['path']} ({u['unit']}) is or lies under a symlink", file=sys.stderr)
            return 2
        try:
            current[u['path']] = file_sha256(u['path'])
        except FileNotFoundError:
            current[u['path']] = None
    paths, refusals = plan(units, current, target)
    if refusals:
        for r in refusals:
            print(f'refused: {r}', file=sys.stderr)
        return 2

    print(f'artifact {short(target)} verified; {len(units)} unit(s) run cipherscan-indexer here')
    rows, failed = [], False
    for entry in paths:
        path = entry['path']
        if entry['kind'] == 'live':
            for u in entry['units']:
                match = 'matches' if entry['old'] == target else 'differs'
                rows.append((u['unit'], path, short(entry['old']), short(entry['old']),
                             f'deployed separately; build {match} the artifact'))
            continue
        restart = []
        for u in entry['units']:
            if u['active'] == 'inactive':
                continue
            if entry['write']:
                restart.append(u['unit'])
            else:
                pid = unit_state(u['unit']).get('MainPID')
                if process_uses_file(pid, path) is False:
                    restart.append(u['unit'])
        backup = None
        if args.dry_run:
            action = ('would install' if entry['write'] else 'up to date')
            for u in entry['units']:
                note = 'left stopped' if u['active'] == 'inactive' else (
                    'would restart' if u['unit'] in restart else 'no restart')
                rows.append((u['unit'], path, short(entry['old']), short(target), f'{action}; {note}'))
            continue
        if entry['write']:
            backup = install_file(args.artifact, path, entry['old'], target)
        results = restart_and_verify(restart, args.settle) if restart else {}
        for u in entry['units']:
            if u['active'] == 'inactive':
                note = 'inactive, left stopped'
            elif u['unit'] in results:
                ok, detail = results[u['unit']]
                note = f"restarted, {detail}{'' if ok else ' FAILED'}"
                failed |= not ok
            else:
                note = 'running the installed build, not restarted'
            action = 'installed' if entry['write'] else 'up to date'
            if backup:
                action += f', backup {os.path.basename(backup)}'
            rows.append((u['unit'], path, short(entry['old']), short(target), f'{action}; {note}'))

    width = max(len(r[0]) for r in rows)
    for unit, path, old, new, note in rows:
        print(f'{unit:<{width}}  {old} -> {new}  {path}  {note}')
    if args.dry_run:
        print('dry run: nothing changed')
    if lock:
        lock.close()
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())

#!/usr/bin/env python3
"""Host security/clock state for the node_exporter textfile collector.

Runs as root every minute (zecblock-host-textfile.timer) on every fleet host and
atomically writes <dir>/zecblock_host.prom. It reads local state only and
exports aggregate gauges/counters. No addresses, peers or packet contents.

  - CVE-2026-98432 stopgap: presence of `table ip cve_2026_98432` and its drop
    counter (packets/bytes of IPv4 TCP with IP options dropped at raw prerouting).
  - net.mptcp.enabled.
  - Pending reboot (/run/reboot-required) and running vs newest installed kernel.
  - chrony tracking: offset, stratum, root delay/dispersion, leap status.
  - API traffic relay: where the explorer API writes its own counters to
    /run/zecblock-api-mainnet/zecblock_api.prom (zecblock explorer
    server/deploy/api-traffic-metrics), copy them to <dir>/zecblock_api.prom
    after checking that every line is an allowlisted zecblock_api_* series.
    The API runs sandboxed and cannot write the collector directory itself.
    The source is opened without following symlinks and without blocking, and
    must be a small regular file owned by the owner of its directory and not
    writable by others. The file holds totals only: no IPs, prefixes, paths or
    keys.
  - cipherscan-indexer build per unit: for every loaded cipherscan-* service
    whose ExecStart runs a file named cipherscan-indexer (also through a
    wrapper such as flock), the first 12 hex of the binary's SHA-256, its path,
    subcommand, network and mtime. Network follows the indexer's own rule
    (NETWORK, from the unit's Environment=/EnvironmentFile= or WorkingDirectory
    .env); only NETWORK and ZEBRA_STATE_PATH are read from those files, never
    exported, and no other key is kept. Hashes are cached by
    (device, inode, size, mtime) in /var/lib/zecblock-host-textfile.
  - Orphan-collector journals: count of <hash>.undecoded blocks the collector
    saved because its build could not decode them, per journal directory.
  - Wallet server (hosts where one of WALLET_UNITS is enabled): fetches the ten
    blocks ending two below its tip over gRPC on loopback, then runs the same
    range through the API's inbox scan. The reported tip alone is not enough:
    lightwalletd takes it from the node, so it looks current while every block
    request fails (2026-12-17 to 22). Only heights are requested or exported.

Usage: zecblock-host-textfile.py [--dir /var/lib/prometheus/node-exporter]
"""
import argparse
import glob
import hashlib
import json
import os
import re
import shlex
import stat
import struct
import subprocess
import sys
import tempfile
import time

NFT_TABLE = 'cve_2026_98432'
DEFAULT_DIR = '/var/lib/prometheus/node-exporter'
OUTPUT = 'zecblock_host.prom'
API_SOURCE = '/run/zecblock-api-mainnet/zecblock_api.prom'
API_OUTPUT = 'zecblock_api.prom'
# Per-route request and latency series raised this from 64 KiB.
API_MAX_BYTES = 512 * 1024
# Exact series the API may publish (explorer server/api/abuse-guards.js), each
# with the only label it may carry. Anything else rejects the whole file.
API_SERIES = {
    'zecblock_api_requests_total': None,
    'zecblock_api_address_requests_total': None,
    'zecblock_api_service_key_requests_total': None,
    'zecblock_api_responses_total': r'class="[1-5]xx"',
    'zecblock_api_rejected_total': r'reason="(rate_limited|busy)"',
    'zecblock_api_in_flight': None,
    'zecblock_api_last_minute_requests': None,
    'zecblock_api_last_minute_address_requests': None,
    'zecblock_api_last_minute_distinct_networks': None,
    'zecblock_api_last_minute_top_network_share': None,
    'zecblock_api_last_minute_service_key_requests': r'key_id="[0-9a-f]{8}"',
    'zecblock_api_metrics_updated_seconds': None,
    # Per Express route pattern (never a concrete id): explorer abuse-guards.js routePattern().
    'zecblock_api_route_requests_total': r'route="[A-Za-z0-9_:/.*()-]{1,96}",method="(GET|POST|HEAD|OTHER)",class="[1-5]xx"',
    'zecblock_api_route_duration_seconds': r'(?!)',
    'zecblock_api_route_duration_seconds_bucket': r'route="[A-Za-z0-9_:/.*()-]{1,96}",le="([0-9]+(\.[0-9]+)?|\+Inf)"',
    'zecblock_api_route_duration_seconds_sum': r'route="[A-Za-z0-9_:/.*()-]{1,96}"',
    'zecblock_api_route_duration_seconds_count': r'route="[A-Za-z0-9_:/.*()-]{1,96}"',
}
API_VALUE = r'[0-9]+(\.[0-9]+)?'
API_COMMENT = re.compile(r'^# (HELP|TYPE) (zecblock_api_[a-z_]+) [A-Za-z0-9 ().,_/-]*$')


def escape_label(value):
    return str(value).replace('\\', '\\\\').replace('\n', '\\n').replace('"', '\\"')


class Metrics:
    def __init__(self):
        self._order = []
        self._meta = {}
        self._samples = {}

    def add(self, name, value, help_text, mtype='gauge', labels=None):
        if name not in self._meta:
            self._order.append(name)
            self._meta[name] = (help_text, mtype)
            self._samples[name] = []
        if value is None:
            return
        if isinstance(value, bool):
            value = int(value)
        label_text = ''
        if labels:
            label_text = '{' + ','.join(f'{k}="{escape_label(v)}"' for k, v in sorted(labels.items())) + '}'
        self._samples[name].append(f'{name}{label_text} {format_value(value)}')

    def render(self):
        lines = []
        for name in self._order:
            help_text, mtype = self._meta[name]
            lines.append(f'# HELP {name} {help_text}')
            lines.append(f'# TYPE {name} {mtype}')
            lines.extend(self._samples[name])
        return '\n'.join(lines) + '\n'


def format_value(value):
    if isinstance(value, int):
        return str(value)
    return repr(float(value))


def parse_nft(json_text):
    """Return (present, dropped_packets, dropped_bytes, drop_rules) from `nft -j list table`."""
    doc = json.loads(json_text)
    present = False
    packets = 0
    nbytes = 0
    rules = 0
    for item in doc.get('nftables', []):
        table = item.get('table')
        if table and table.get('family') == 'ip' and table.get('name') == NFT_TABLE:
            present = True
        rule = item.get('rule')
        if not rule or rule.get('table') != NFT_TABLE or rule.get('family') != 'ip':
            continue
        exprs = rule.get('expr', [])
        if not any(isinstance(e, dict) and 'drop' in e for e in exprs):
            continue
        for e in exprs:
            if isinstance(e, dict) and isinstance(e.get('counter'), dict):
                rules += 1
                packets += int(e['counter'].get('packets', 0))
                nbytes += int(e['counter'].get('bytes', 0))
    return present, packets, nbytes, rules


CHRONY_FIELDS = [
    'ref_id', 'ref_name', 'stratum', 'ref_time', 'system_time', 'last_offset',
    'rms_offset', 'frequency_ppm', 'residual_frequency_ppm', 'skew_ppm',
    'root_delay', 'root_dispersion', 'update_interval', 'leap_status',
]


def parse_chrony(csv_line):
    """Parse one `chronyc -c tracking` line into a dict, or raise ValueError."""
    parts = csv_line.strip().split(',')
    if len(parts) != len(CHRONY_FIELDS):
        raise ValueError(f'unexpected chronyc field count {len(parts)}')
    row = dict(zip(CHRONY_FIELDS, parts))
    out = {'leap_status': row['leap_status'], 'ref_id': row['ref_id']}
    for key in ('stratum',):
        out[key] = int(row[key])
    for key in ('ref_time', 'system_time', 'last_offset', 'rms_offset', 'frequency_ppm',
                'residual_frequency_ppm', 'skew_ppm', 'root_delay', 'root_dispersion', 'update_interval'):
        out[key] = float(row[key])
    out['synchronised'] = (row['leap_status'] != 'Not synchronised'
                           and 1 <= out['stratum'] <= 15
                           and row['ref_id'].strip('0') != '')
    return out


def kernel_sort_key(release):
    return [int(p) if p.isdigit() else p for p in re.split(r'(\d+)', release)]


def newest_installed_kernel(boot_dir='/boot'):
    releases = [os.path.basename(p)[len('vmlinuz-'):] for p in glob.glob(os.path.join(boot_dir, 'vmlinuz-*'))]
    releases = [r for r in releases if r and not r.endswith('.old')]
    return max(releases, key=kernel_sort_key) if releases else None


def run(cmd, timeout=10):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)


def collect(m, *, nft_runner=None, chrony_runner=None, root='/'):
    nft_runner = nft_runner or (lambda: run(['nft', '-j', 'list', 'table', 'ip', NFT_TABLE]))
    chrony_runner = chrony_runner or (lambda: run(['chronyc', '-c', '-n', 'tracking']))

    # CVE-2026-98432 nftables stopgap.
    present, packets, nbytes, rules = False, None, None, 0
    try:
        res = nft_runner()
        if res.returncode == 0:
            present, packets, nbytes, rules = parse_nft(res.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        present = False
    present = present and rules > 0
    m.add('zecblock_cve_2026_98432_nft_table_present', present,
          'CVE-2026-98432 stopgap nftables table with a counted drop rule is loaded (1) or not (0).')
    m.add('zecblock_cve_2026_98432_nft_drop_rules', rules if present else 0,
          'Counted drop rules in table ip cve_2026_98432.')
    m.add('zecblock_cve_2026_98432_nft_dropped_packets_total', packets if present else None,
          'IPv4 TCP packets with IP options dropped by the stopgap since the table was loaded.', 'counter')
    m.add('zecblock_cve_2026_98432_nft_dropped_bytes_total', nbytes if present else None,
          'Bytes of IPv4 TCP packets with IP options dropped since the table was loaded.', 'counter')

    mptcp = read_int(os.path.join(root, 'proc/sys/net/mptcp/enabled'))
    m.add('zecblock_mptcp_enabled', mptcp, 'net.mptcp.enabled sysctl (expected 0 on every host).')

    # Pending reboot and kernel.
    flag = os.path.join(root, 'run/reboot-required')
    required = os.path.exists(flag)
    m.add('zecblock_reboot_required', required, 'The /run/reboot-required marker exists.')
    m.add('zecblock_reboot_required_since_timestamp_seconds', os.stat(flag).st_mtime if required else None,
          'Modification time of /run/reboot-required.')
    pkgs = os.path.join(root, 'run/reboot-required.pkgs')
    count = None
    if required and os.path.exists(pkgs):
        with open(pkgs, encoding='utf-8', errors='replace') as f:
            count = len({line.strip() for line in f if line.strip()})
    m.add('zecblock_reboot_required_packages', count, 'Distinct packages listed in /run/reboot-required.pkgs.')
    running = os.uname().release
    newest = newest_installed_kernel(os.path.join(root, 'boot'))
    m.add('zecblock_kernel_info', 1, 'Running and newest installed kernel release.',
          labels={'running': running, 'newest_installed': newest or 'unknown'})
    m.add('zecblock_kernel_newer_installed', int(newest is not None and newest != running),
          'A newer kernel than the running one is installed (reboot needed to use it).')

    # chrony.
    tracking = None
    try:
        res = chrony_runner()
        if res.returncode == 0:
            tracking = parse_chrony(res.stdout.splitlines()[0])
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        tracking = None
    m.add('zecblock_chrony_up', tracking is not None, 'chronyc tracking answered and parsed.')
    if tracking:
        m.add('zecblock_chrony_synchronised', tracking['synchronised'],
              'chrony has a selected reference, stratum 1-15 and leap status is not "Not synchronised".')
        m.add('zecblock_chrony_leap_normal', tracking['leap_status'] == 'Normal', 'chrony leap status is Normal.')
        m.add('zecblock_chrony_stratum', tracking['stratum'], 'chrony stratum.')
        m.add('zecblock_chrony_system_time_offset_seconds', tracking['system_time'],
              'chronyc -c tracking "System time": current offset of the system clock from chrony\'s estimate of true time (sign as reported by chronyc).')
        m.add('zecblock_chrony_last_offset_seconds', tracking['last_offset'], 'Offset measured at the last clock update.')
        m.add('zecblock_chrony_rms_offset_seconds', tracking['rms_offset'], 'Long-term RMS offset.')
        m.add('zecblock_chrony_root_delay_seconds', tracking['root_delay'], 'Root delay to the stratum-1 source.')
        m.add('zecblock_chrony_root_dispersion_seconds', tracking['root_dispersion'], 'Root dispersion.')
        m.add('zecblock_chrony_frequency_ppm', tracking['frequency_ppm'], 'Clock frequency error in ppm.')
        m.add('zecblock_chrony_last_update_age_seconds', max(0.0, time.time() - tracking['ref_time'])
              if tracking['ref_time'] > 0 else None, 'Seconds since chrony last updated the clock.')


def read_int(path):
    try:
        with open(path, encoding='ascii') as f:
            return int(f.read().strip())
    except (OSError, ValueError):
        return None


def write_atomic(directory, name, text):
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.' + name + '.', dir=directory)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(text)
        os.chmod(tmp, 0o644)
        os.replace(tmp, os.path.join(directory, name))
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def valid_api_line(line):
    comment = API_COMMENT.match(line)
    if comment:
        return comment.group(2) in API_SERIES
    for name, label in API_SERIES.items():
        labels = r'\{' + label + r'\}' if label else ''
        if re.fullmatch(re.escape(name) + labels + ' ' + API_VALUE, line):
            return True
    return False


def valid_api_metrics(text):
    """True when every line is an allowlisted zecblock_api_* sample or its HELP/TYPE."""
    lines = [line for line in text.splitlines() if line.strip()]
    return bool(lines) and all(valid_api_line(line) for line in lines)


def read_api_source(source):
    """Read the API's file safely as root, or raise OSError/ValueError.

    No symlinks (O_NOFOLLOW), no blocking on FIFOs or devices (O_NONBLOCK), a
    regular file owned by its directory's owner, not group/world writable, and
    at most API_MAX_BYTES.
    """
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, 'O_CLOEXEC', 0))
    try:
        st = os.fstat(fd)
        parent = os.stat(os.path.dirname(source) or '.')
        if not stat.S_ISREG(st.st_mode):
            raise ValueError('not a regular file')
        if st.st_uid != parent.st_uid or st.st_mode & 0o022:
            raise ValueError('unexpected owner or permissions')
        if st.st_size > API_MAX_BYTES:
            raise ValueError('too large')
        chunks, size = [], 0
        while size <= API_MAX_BYTES:
            chunk = os.read(fd, 8192)
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
        if size > API_MAX_BYTES:
            raise ValueError('too large')
        return b''.join(chunks)
    finally:
        os.close(fd)


def relay_api_metrics(m, source, directory):
    """Copy the API's own counters into the collector directory, or remove a stale copy."""
    target = os.path.join(directory, API_OUTPUT)

    def remove_copy():
        try:
            os.unlink(target)
        except FileNotFoundError:
            pass

    raw = None
    try:
        raw = read_api_source(source)
    except FileNotFoundError:
        remove_copy()
        return
    except (OSError, ValueError):
        pass
    text = raw.decode('utf-8', errors='replace') if raw is not None else ''
    ok = raw is not None and valid_api_metrics(text)
    m.add('zecblock_api_metrics_relay_ok', int(ok), 'API traffic counters were copied for the collector (1) or rejected (0).')
    if ok:
        write_atomic(directory, API_OUTPUT, text if text.endswith('\n') else text + '\n')
    else:
        remove_copy()  # never leave an older copy published after a rejection


# --- cipherscan-indexer artifact fingerprints -------------------------------
# Keep the pure parsing helpers in step with deploy/deploy-indexer-artifact.py
# (deploy/test_indexer_artifact.py checks both on the same fixtures).

INDEXER_BINARY = 'cipherscan-indexer'
INDEXER_UNIT_GLOB = 'cipherscan-*'
INDEXER_MAX_BYTES = 512 * 1024 * 1024
ENV_FILE_MAX_BYTES = 64 * 1024
ARTIFACT_CACHE = '/var/lib/zecblock-host-textfile/indexer-artifacts.json'
UNIT_NAME = re.compile(r'^[A-Za-z0-9@._:-]{1,128}\.service$')
SUBCOMMAND = re.compile(r'^[a-z][a-z0-9-]{0,39}$')
EXEC_ARGV = re.compile(r'argv\[\]=(.*?) ; ignore_errors=')


def parse_list_units(text):
    """[(unit, load, active, sub)] from `systemctl list-units --plain --no-legend`.

    Failed units can carry a leading marker ("●" or "*") even with --plain.
    """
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
    """Blocks of `systemctl show -p ... unit...` as [{key: [values]}] (one per unit, in order)."""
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
    """Argument vectors from ExecStart= values ("{ path=... ; argv[]=... ; ignore_errors=... }")."""
    out = []
    for value in values:
        for argv in EXEC_ARGV.findall(value):
            if argv.strip():
                out.append(argv.split())
    return out


def indexer_invocation(argv):
    """(binary path, subcommand) when argv runs cipherscan-indexer, also through a wrapper
    such as `/usr/bin/flock -n <lock> <bin> live`; else None."""
    for i, word in enumerate(argv):
        if word.startswith('/') and os.path.basename(word) == INDEXER_BINARY:
            sub = next((w for w in argv[i + 1:] if not w.startswith('-')), '')
            return word, sub if SUBCOMMAND.match(sub) else 'unknown'
    return None


def env_files(values):
    """Paths from EnvironmentFiles= values ("/etc/x.env (ignore_errors=no)")."""
    return [v.split(' (', 1)[0].strip() for v in values if v.strip()]


def parse_env_text(text, keys):
    """Only the wanted KEY=VALUE assignments from a systemd/dotenv style file."""
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#') or line.startswith(';'):
            continue
        if line.startswith('export '):
            line = line[len('export '):].lstrip()
        key, sep, value = line.partition('=')
        key = key.strip()
        if sep and key in keys:
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in '"\'':
                value = value[1:-1]
            out[key] = value
    return out


def parse_inline_env(values, keys):
    out = {}
    for value in values:
        try:
            words = shlex.split(value)
        except ValueError:
            continue
        for word in words:
            key, sep, val = word.partition('=')
            if sep and key in keys:
                out[key] = val
    return out


def indexer_network(unit, env):
    """The network the indexer serves, mirroring src/config.rs: NETWORK, else a
    ZEBRA_STATE_PATH containing "testnet", else mainnet. Unit names containing
    "crosslink" are their own network; "testnet" in the unit name is the last hint."""
    if 'crosslink' in unit:
        return 'crosslink'
    if 'NETWORK' in env:
        net = env['NETWORK'].strip().lower()
        return net if net in ('testnet', 'regtest') else 'mainnet'
    if 'testnet' in env.get('ZEBRA_STATE_PATH', ''):
        return 'testnet'
    return 'testnet' if 'testnet' in unit else 'mainnet'


NETWORK_KEYS = ('NETWORK', 'ZEBRA_STATE_PATH')


def read_small_text(path, limit):
    with open(path, 'rb') as f:
        data = f.read(limit + 1)
    if len(data) > limit:
        raise ValueError('too large')
    return data.decode('utf-8', errors='replace')


def unit_environment(block, reader=read_small_text):
    """NETWORK/ZEBRA_STATE_PATH as the indexer would see them. Precedence like
    systemd + dotenvy: EnvironmentFile= over Environment=, both over the .env
    in WorkingDirectory. Other keys (credentials) are never kept."""
    env = {}
    workdir = (block.get('WorkingDirectory') or [''])[0]
    if workdir.startswith('/'):
        try:
            env.update(parse_env_text(reader(os.path.join(workdir, '.env'), ENV_FILE_MAX_BYTES), NETWORK_KEYS))
        except (OSError, ValueError):
            pass
    env.update(parse_inline_env(block.get('Environment', []), NETWORK_KEYS))
    for path in env_files(block.get('EnvironmentFiles', [])):
        try:
            env.update(parse_env_text(reader(path, ENV_FILE_MAX_BYTES), NETWORK_KEYS))
        except (OSError, ValueError):
            pass
    return env


def discover_indexer_units(runner):
    """[{unit, active, path, command, block}] for every loaded cipherscan-* service that
    runs cipherscan-indexer. Raises OSError/SubprocessError/ValueError if systemctl fails."""
    res = runner(['systemctl', 'list-units', '--all', '--plain', '--no-legend', '--no-pager',
                  '--type=service', INDEXER_UNIT_GLOB])
    if res.returncode != 0:
        raise ValueError('systemctl list-units failed')
    listed = [(u, active) for u, load, active, _ in parse_list_units(res.stdout) if load == 'loaded']
    if not listed:
        return []
    res = runner(['systemctl', 'show', '--no-pager', '-p', 'Id', '-p', 'ExecStart', '-p', 'Environment',
                  '-p', 'EnvironmentFiles', '-p', 'WorkingDirectory', *[u for u, _ in listed]])
    if res.returncode != 0:
        raise ValueError('systemctl show failed')
    blocks = {b.get('Id', [''])[0]: b for b in parse_show(res.stdout)}
    found = []
    for unit, active in listed:
        block = blocks.get(unit)
        if not block:
            continue
        for argv in exec_argvs(block.get('ExecStart', [])):
            hit = indexer_invocation(argv)
            if hit:
                found.append({'unit': unit, 'active': active, 'path': hit[0], 'command': hit[1], 'block': block})
                break
    return found


def file_sha256(path, cache):
    """(sha256 hex, mtime) of a regular file; reuse cache[path] while dev/inode/size/mtime match."""
    fd = os.open(path, os.O_RDONLY | getattr(os, 'O_CLOEXEC', 0) | getattr(os, 'O_NONBLOCK', 0))
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError('not a regular file')
        if st.st_size > INDEXER_MAX_BYTES:
            raise ValueError('too large')
        key = [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns]
        hit = cache.get(path)
        if isinstance(hit, dict) and hit.get('key') == key and re.fullmatch(r'[0-9a-f]{64}', str(hit.get('sha256'))):
            return hit['sha256'], st.st_mtime
        digest = hashlib.sha256()
        while True:
            chunk = os.read(fd, 1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
        cache[path] = {'key': key, 'sha256': digest.hexdigest()}
        return cache[path]['sha256'], st.st_mtime
    finally:
        os.close(fd)


def load_cache(path):
    try:
        with open(path, encoding='utf-8') as f:
            doc = json.load(f)
        return doc if isinstance(doc, dict) else {}
    except (OSError, ValueError):
        return {}


def save_cache(path, cache):
    try:
        write_atomic(os.path.dirname(path), os.path.basename(path), json.dumps(cache, sort_keys=True))
    except OSError:
        pass  # no state directory: hash again next run


def collect_indexer_artifacts(m, *, runner=None, cache_path=ARTIFACT_CACHE, env_reader=read_small_text):
    """zecblock_indexer_artifact_* for every loaded unit that runs cipherscan-indexer.

    One unreadable unit or binary counts as an error; it never fails the run."""
    runner = runner or (lambda cmd: run(cmd, timeout=8))
    errors = 0
    try:
        units = discover_indexer_units(runner)
        discovered = True
    except (OSError, subprocess.SubprocessError, ValueError):
        units, discovered = [], False
    m.add('zecblock_indexer_artifact_discovery_ok', discovered,
          'systemctl listed the cipherscan-* units on this host (1) or failed (0).')
    cache = load_cache(cache_path) if units else {}
    before = json.dumps(cache, sort_keys=True)
    m.add('zecblock_indexer_artifact_info', None,
          'Build running each loaded unit that runs cipherscan-indexer: first 12 hex of the binary SHA-256.')
    m.add('zecblock_indexer_artifact_mtime_seconds', None, 'Modification time of the binary a unit runs.')
    m.add('zecblock_indexer_unit_running', None,
          'The unit is not inactive (active, activating, reloading or failed count as running).')
    live_paths = set()
    for u in units:
        network = indexer_network(u['unit'], unit_environment(u['block'], env_reader))
        m.add('zecblock_indexer_unit_running', u['active'] != 'inactive',
              'The unit is not inactive (active, activating, reloading or failed count as running).',
              labels={'unit': u['unit']})
        try:
            digest, mtime = file_sha256(u['path'], cache)
        except (OSError, ValueError):
            errors += 1
            continue
        live_paths.add(u['path'])
        m.add('zecblock_indexer_artifact_info', 1,
              'Build running each loaded unit that runs cipherscan-indexer: first 12 hex of the binary SHA-256.',
              labels={'unit': u['unit'], 'sha256': digest[:12], 'path': u['path'],
                      'network': network, 'command': u['command']})
        m.add('zecblock_indexer_artifact_mtime_seconds', round(mtime, 3),
              'Modification time of the binary a unit runs.', labels={'unit': u['unit']})
    m.add('zecblock_indexer_artifact_errors', errors,
          'Indexer units whose binary could not be read or hashed in this run.')
    if units:
        cache = {p: v for p, v in cache.items() if p in live_paths}
        if json.dumps(cache, sort_keys=True) != before:
            save_cache(cache_path, cache)


# --- orphan-collector journals: blocks the collector could not decode --------

UNDECODED_SUFFIX = '.undecoded'
UNDECODED_NAME = re.compile(r'^[0-9a-f]{64}\.undecoded$')
LOCAL_JOURNAL = '/var/lib/cipherscan-orphan-collector'
REMOTE_JOURNALS = '/var/lib/cipherscan-remote-collector'


def journal_dirs(local=LOCAL_JOURNAL, remote_root=REMOTE_JOURNALS):
    """[(label, path)]: the local journal and each remote-collector instance directory.

    Missing directories are skipped; symlinks are never followed."""
    out = []
    if os.path.isdir(local) and not os.path.islink(local):
        out.append((os.path.basename(local.rstrip('/')), local))
    try:
        with os.scandir(remote_root) as it:
            for entry in sorted(it, key=lambda e: e.name):
                if entry.is_dir(follow_symlinks=False):
                    out.append((entry.name, entry.path))
    except FileNotFoundError:
        pass
    except OSError:
        out.append((os.path.basename(remote_root.rstrip('/')), remote_root))  # surfaces as a scan error
    return out


def count_undecoded(path):
    count = 0
    with os.scandir(path) as it:
        for entry in it:
            if UNDECODED_NAME.match(entry.name) and entry.is_file(follow_symlinks=False):
                count += 1
    return count


def collect_undecoded(m, *, local=LOCAL_JOURNAL, remote_root=REMOTE_JOURNALS):
    m.add('zecblock_capture_undecoded_records', None,
          'Blocks a collector saved as <hash>.undecoded because its build could not decode them.')
    errors = 0
    for label, path in journal_dirs(local, remote_root):
        try:
            n = count_undecoded(path)
        except FileNotFoundError:
            continue
        except OSError:
            errors += 1
            continue
        m.add('zecblock_capture_undecoded_records', n,
              'Blocks a collector saved as <hash>.undecoded because its build could not decode them.',
              labels={'journal': label})
    m.add('zecblock_capture_undecoded_scan_errors', errors, 'Collector journal directories that could not be listed.')


WALLET_UNITS = ('lightwalletd.service', 'ztreamer.service')
WALLET_GRPC = 'http://127.0.0.1:9067/cash.z.wallet.sdk.rpc.CompactTxStreamer/'
WALLET_SCAN = 'http://127.0.0.1:3001/api/lightwalletd/scan'
WALLET_BLOCKS = 10
WALLET_TIP_MARGIN = 2  # the newest blocks may still be on their way into the cache


def curl(args, body):
    """(headers and trailers, body) of a loopback POST, or None when curl fails."""
    res = subprocess.run(
        ['curl', '-sS', '--noproxy', '*', '--max-time', '5', '--max-filesize', '33554432', '--data-binary', '@-',
         '-D', '/dev/stderr', '-o', '-', *args],
        input=body, capture_output=True, timeout=8, check=False)
    if res.returncode != 0:
        return None
    return res.stderr.decode('latin-1'), res.stdout


def varint(n):
    out = bytearray()
    while n > 127:
        out.append(n & 127 | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def read_varint(data, pos):
    value = shift = 0
    while True:
        byte = data[pos]
        pos += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, pos
        shift += 7
        if shift > 63:
            raise ValueError('varint too long')


def message_height(data, field):
    """The varint `field` of a protobuf message (0 when absent)."""
    pos = 0
    while pos < len(data):
        key, pos = read_varint(data, pos)
        wire = key & 7
        if wire == 0:
            value, pos = read_varint(data, pos)
            if key >> 3 == field:
                return value
        elif wire == 2:
            size, pos = read_varint(data, pos)
            pos += size
        elif wire in (1, 5):
            pos += 8 if wire == 1 else 4
        else:
            raise ValueError('unexpected wire type')
    return 0


def grpc_call(method, message, http=curl):
    """Response messages of a plaintext gRPC call. Raises ValueError unless grpc-status is 0."""
    reply = http(['--http2-prior-knowledge', '-H', 'content-type: application/grpc', '-H', 'te: trailers',
                  WALLET_GRPC + method], b'\0' + struct.pack('>I', len(message)) + message)
    if reply is None or not re.search(r'(?mi)^grpc-status: *0\s*$', reply[0]):
        raise ValueError('gRPC call failed')
    out, data, pos = [], reply[1], 0
    while pos < len(data):
        if len(data) < pos + 5:
            raise ValueError('truncated frame')
        compressed, size = struct.unpack('>BI', data[pos:pos + 5])
        pos += 5
        if compressed or len(data) < pos + size:
            raise ValueError('unexpected frame')
        out.append(data[pos:pos + size])
        pos += size
    return out


def wallet_expected(runner):
    for unit in WALLET_UNITS:
        res = runner(['systemctl', 'is-enabled', unit])
        if res.stdout.strip() == 'enabled':
            return True
    return False


def collect_wallet_server(m, *, runner=run, http=curl, network='mainnet'):
    try:
        if not wallet_expected(runner):
            return
    except (OSError, subprocess.SubprocessError):
        return  # WalletServerCheckMissing covers a host that should have reported
    tip = None
    blocks_ok = scan_ok = False
    errors = (OSError, subprocess.SubprocessError, ValueError, IndexError)
    try:
        tip = message_height(grpc_call('GetLatestBlock', b'', http)[0], 1) or None
    except errors:
        pass
    if tip and tip > WALLET_BLOCKS + WALLET_TIP_MARGIN:
        end = tip - WALLET_TIP_MARGIN
        want = list(range(end - WALLET_BLOCKS + 1, end + 1))
        ids = [b'\x08' + varint(h) for h in (want[0], end)]
        try:
            blocks = grpc_call('GetBlockRange', b''.join(
                bytes([(i + 1) << 3 | 2]) + varint(len(b)) + b for i, b in enumerate(ids)), http)
            blocks_ok = [message_height(b, 2) for b in blocks] == want
        except errors:
            pass
        try:
            reply = http(['-H', 'content-type: application/json', '--fail', WALLET_SCAN],
                         json.dumps({'startHeight': want[0], 'endHeight': end}).encode())
            scan = json.loads(reply[1]) if reply else {}
            scan_ok = [int(b['height']) for b in scan.get('blocks', [])] == want
        except (*errors, KeyError, TypeError, AttributeError):
            pass
    labels = {'network': network}
    m.add('zecblock_wallet_server_up', tip is not None, 'The wallet server answered GetLatestBlock on loopback.', labels=labels)
    m.add('zecblock_wallet_server_tip_height', tip, 'Height the wallet server reports as its tip.', labels=labels)
    m.add('zecblock_wallet_server_recent_blocks_ok', blocks_ok,
          'The wallet server returned every one of ten recent compact blocks.', labels=labels)
    m.add('zecblock_inbox_scan_ok', scan_ok, 'The API inbox scan returned the same ten recent blocks.', labels=labels)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--dir', default=DEFAULT_DIR)
    ap.add_argument('--stdout', action='store_true', help='print instead of writing the textfile')
    ap.add_argument('--api-metrics', default=API_SOURCE, help='API traffic counters to relay (absent on hosts without the API)')
    ap.add_argument('--artifact-cache', default=ARTIFACT_CACHE, help='SHA-256 cache of indexer binaries')
    args = ap.parse_args(argv)
    m = Metrics()
    started = time.time()
    collect(m)
    collect_indexer_artifacts(m, cache_path=args.artifact_cache)
    collect_undecoded(m)
    collect_wallet_server(m)
    if not args.stdout:
        relay_api_metrics(m, args.api_metrics, args.dir)
    m.add('zecblock_host_textfile_duration_seconds', round(time.time() - started, 6), 'Collector run time.')
    m.add('zecblock_host_textfile_last_run_timestamp_seconds', round(time.time(), 3), 'Collector finish time.')
    text = m.render()
    if args.stdout:
        sys.stdout.write(text)
    else:
        write_atomic(args.dir, OUTPUT, text)


if __name__ == '__main__':
    main()

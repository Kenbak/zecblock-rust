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

Usage: zecblock-host-textfile.py [--dir /var/lib/prometheus/node-exporter]
"""
import argparse
import glob
import json
import os
import re
import stat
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


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--dir', default=DEFAULT_DIR)
    ap.add_argument('--stdout', action='store_true', help='print instead of writing the textfile')
    ap.add_argument('--api-metrics', default=API_SOURCE, help='API traffic counters to relay (absent on hosts without the API)')
    args = ap.parse_args(argv)
    m = Metrics()
    started = time.time()
    collect(m)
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

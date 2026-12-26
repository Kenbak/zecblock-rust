"""Unit and consistency tests for deploy/monitoring (no network, no root, no YAML library)."""
import hashlib
import importlib.util
import ipaddress
import json
import os
import pathlib
import re
import subprocess
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent / 'monitoring'


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


host = load('zecblock_host_textfile', 'exporters/zecblock-host-textfile.py')
capture = load('zecblock_capture_exporter', 'exporters/zecblock-capture-exporter.py')
render_am = load('render_alertmanager', 'alertmanager/render-alertmanager.py')
install = load('monitoring_install', 'install.py')

NFT_JSON = json.dumps({'nftables': [
    {'metainfo': {'version': '1.0.9', 'json_schema_version': 1}},
    {'table': {'family': 'ip', 'name': 'cve_2026_98432', 'handle': 7}},
    {'chain': {'family': 'ip', 'table': 'cve_2026_98432', 'name': 'prerouting', 'handle': 1,
               'type': 'filter', 'hook': 'prerouting', 'prio': -300, 'policy': 'accept'}},
    {'rule': {'family': 'ip', 'table': 'cve_2026_98432', 'chain': 'prerouting', 'handle': 2, 'expr': [
        {'match': {'op': '==', 'left': {'meta': {'key': 'l4proto'}}, 'right': 'tcp'}},
        {'match': {'op': '!=', 'left': {'payload': {'protocol': 'ip', 'field': 'hdrlength'}}, 'right': 5}},
        {'counter': {'packets': 12, 'bytes': 720}},
        {'drop': None}]}},
]})
CHRONY = 'A9FEA97B,169.254.169.123,3,1762300000.123456789,-0.000012345,0.000001234,0.000020000,-12.345,0.001,0.010,0.000500,0.000250,64.2,Normal\n'


class Result:
    def __init__(self, returncode, stdout=''):
        self.returncode, self.stdout = returncode, stdout


class HostTextfileTests(unittest.TestCase):
    def test_parse_nft_counts_drop_rule(self):
        self.assertEqual(host.parse_nft(NFT_JSON), (True, 12, 720, 1))

    def test_rule_without_drop_is_not_protection(self):
        doc = json.loads(NFT_JSON)
        doc['nftables'][3]['rule']['expr'].pop()
        present, _, _, rules = host.parse_nft(json.dumps(doc))
        self.assertTrue(present)
        self.assertEqual(rules, 0)

    def test_parse_chrony(self):
        t = host.parse_chrony(CHRONY)
        self.assertEqual(t['stratum'], 3)
        self.assertAlmostEqual(t['system_time'], -0.000012345)
        self.assertTrue(t['synchronised'])
        unsynced = host.parse_chrony('00000000,,0,0.0,0.0,0.0,0.0,0.0,0.0,0.0,1.0,1.0,0.0,Not synchronised')
        self.assertFalse(unsynced['synchronised'])
        with self.assertRaises(ValueError):
            host.parse_chrony('a,b,c')

    def test_kernel_sort_is_numeric(self):
        self.assertEqual(max(['6.8.0-99-generic', '6.8.0-147-generic', '6.8.0-149-generic'],
                             key=host.kernel_sort_key), '6.8.0-149-generic')

    def collect(self, nft=Result(0, NFT_JSON), chrony=Result(0, CHRONY), reboot=True):
        with tempfile.TemporaryDirectory() as root:
            r = pathlib.Path(root)
            (r / 'proc/sys/net/mptcp').mkdir(parents=True)
            (r / 'proc/sys/net/mptcp/enabled').write_text('0\n')
            (r / 'boot').mkdir()
            for k in ('6.8.0-147-generic', '6.8.0-149-generic'):
                (r / 'boot' / f'vmlinuz-{k}').write_text('')
            (r / 'run').mkdir()
            if reboot:
                (r / 'run/reboot-required').write_text('*** System restart required ***\n')
                (r / 'run/reboot-required.pkgs').write_text('linux-base\nlinux-image-6.8.0-149-generic\nlinux-base\n')
            m = host.Metrics()
            host.collect(m, nft_runner=lambda: nft, chrony_runner=lambda: chrony, root=root)
            return m.render()

    def test_collect_renders_expected_series(self):
        text = self.collect()
        for line in ('zecblock_cve_2026_98432_nft_table_present 1',
                     'zecblock_cve_2026_98432_nft_dropped_packets_total 12',
                     'zecblock_mptcp_enabled 0',
                     'zecblock_reboot_required 1',
                     'zecblock_reboot_required_packages 2',
                     'zecblock_kernel_newer_installed 1',
                     'zecblock_chrony_up 1',
                     'zecblock_chrony_synchronised 1',
                     'zecblock_chrony_stratum 3'):
            self.assertIn(line + '\n', text)
        self.assertIn('newest_installed="6.8.0-149-generic"', text)
        self.assertIn('# TYPE zecblock_cve_2026_98432_nft_dropped_packets_total counter', text)

    def test_missing_table_and_chrony(self):
        text = self.collect(nft=Result(1), chrony=Result(1), reboot=False)
        self.assertIn('zecblock_cve_2026_98432_nft_table_present 0\n', text)
        self.assertNotRegex(text, r'(?m)^zecblock_cve_2026_98432_nft_dropped_packets_total ')
        self.assertIn('zecblock_chrony_up 0\n', text)
        self.assertIn('zecblock_reboot_required 0\n', text)
        self.assertNotRegex(text, r'(?m)^zecblock_reboot_required_since_timestamp_seconds ')

    def test_label_escaping(self):
        m = host.Metrics()
        m.add('x', 1, 'h', labels={'a': 'q"\\\n'})
        self.assertIn('x{a="q\\"\\\\\\n"} 1', m.render())

    def test_atomic_write(self):
        with tempfile.TemporaryDirectory() as d:
            host.write_atomic(d, 'zecblock_host.prom', 'a 1\n')
            self.assertEqual(os.listdir(d), ['zecblock_host.prom'])

    API_SAMPLE_TEXT = (
        '# HELP zecblock_api_requests_total Outside API requests.\n'
        '# TYPE zecblock_api_requests_total counter\n'
        'zecblock_api_requests_total 7\n'
        'zecblock_api_responses_total{class="2xx"} 5\n'
        'zecblock_api_rejected_total{reason="busy"} 1\n'
        'zecblock_api_last_minute_top_network_share 0.833\n'
        'zecblock_api_last_minute_service_key_requests{key_id="8254c329"} 1\n'
        'zecblock_api_metrics_updated_seconds 1796636398\n'
    )

    def test_api_metrics_relayed_when_valid(self):
        with tempfile.TemporaryDirectory() as d:
            src = os.path.join(d, 'src.prom')
            out = os.path.join(d, 'out')
            with open(src, 'w') as f:
                f.write(self.API_SAMPLE_TEXT)
            m = host.Metrics()
            host.relay_api_metrics(m, src, out)
            with open(os.path.join(out, 'zecblock_api.prom')) as f:
                self.assertEqual(f.read(), self.API_SAMPLE_TEXT)
            self.assertIn('zecblock_api_metrics_relay_ok 1', m.render())

    def test_api_metrics_rejected_when_unexpected(self):
        bad = [
            'node_cpu_seconds_total 5\n',
            'zecblock_api_requests_total{ip="203.0.113.7"} 1\n',
            'zecblock_api_requests_total{path="/v1/addresses/t1abc"} 1\n',
            'zecblock_api_requests_total NaN\n',
            '',
        ]
        for text in bad:
            with self.subTest(text=text), tempfile.TemporaryDirectory() as d:
                src = os.path.join(d, 'src.prom')
                with open(src, 'w') as f:
                    f.write(text)
                m = host.Metrics()
                host.relay_api_metrics(m, src, d)
                self.assertFalse(os.path.exists(os.path.join(d, 'zecblock_api.prom')))
                self.assertIn('zecblock_api_metrics_relay_ok 0', m.render())

    def test_api_metrics_rejects_unsafe_sources(self):
        with tempfile.TemporaryDirectory() as d:
            real = os.path.join(d, 'real.prom')
            with open(real, 'w') as f:
                f.write(self.API_SAMPLE_TEXT)
            link = os.path.join(d, 'link.prom')
            os.symlink(real, link)
            fifo = os.path.join(d, 'fifo.prom')
            os.mkfifo(fifo)
            writable = os.path.join(d, 'writable.prom')
            with open(writable, 'w') as f:
                f.write(self.API_SAMPLE_TEXT)
            os.chmod(writable, 0o666)
            for src in (link, fifo, writable):
                with self.subTest(src=os.path.basename(src)):
                    out = os.path.join(d, 'out-' + os.path.basename(src))
                    m = host.Metrics()
                    host.relay_api_metrics(m, src, out)  # must return promptly, even for a FIFO
                    self.assertFalse(os.path.exists(os.path.join(out, 'zecblock_api.prom')))
                    self.assertIn('zecblock_api_metrics_relay_ok 0', m.render())

    def test_api_metrics_rejection_removes_previous_copy(self):
        with tempfile.TemporaryDirectory() as d:
            host.write_atomic(d, 'zecblock_api.prom', self.API_SAMPLE_TEXT)
            src = os.path.join(d, 'src.prom')
            with open(src, 'w') as f:
                f.write('node_cpu_seconds_total 5\n')
            m = host.Metrics()
            host.relay_api_metrics(m, src, d)
            self.assertFalse(os.path.exists(os.path.join(d, 'zecblock_api.prom')))
            self.assertIn('zecblock_api_metrics_relay_ok 0', m.render())

    def test_api_metrics_allowlist_is_exact(self):
        self.assertTrue(host.valid_api_metrics(self.API_SAMPLE_TEXT))
        for line in ('zecblock_api_metrics_relay_ok 1',
                     'zecblock_api_requests_total{class="2xx"} 1',
                     'zecblock_api_rejected_total{reason="other"} 1',
                     'zecblock_api_last_minute_service_key_requests{key_id="XYZ"} 1',
                     '# HELP zecblock_api_requests_total <script>',
                     '# HELP zecblock_api_unknown_total Something.',
                     'zecblock_api_requests_total -1'):
            with self.subTest(line=line):
                self.assertFalse(host.valid_api_metrics(line + '\n'))

    def test_api_route_metrics_allowlisted_by_pattern_only(self):
        ok = (
            '# HELP zecblock_api_route_duration_seconds Response time per route pattern.\n'
            '# TYPE zecblock_api_route_duration_seconds histogram\n'
            'zecblock_api_route_requests_total{route="/v1/blocks/:height",method="GET",class="2xx"} 3\n'
            'zecblock_api_route_requests_total{route="unmatched",method="OTHER",class="4xx"} 1\n'
            'zecblock_api_route_duration_seconds_bucket{route="/v1/blocks/:height",le="0.05"} 2\n'
            'zecblock_api_route_duration_seconds_bucket{route="/v1/blocks/:height",le="+Inf"} 3\n'
            'zecblock_api_route_duration_seconds_sum{route="/v1/blocks/:height"} 0.42\n'
            'zecblock_api_route_duration_seconds_count{route="/v1/blocks/:height"} 3\n'
        )
        self.assertTrue(host.valid_api_metrics(ok))
        for line in ('zecblock_api_route_requests_total{route="/x",method="GET",class="2xx",ip="1.2.3.4"} 1',
                     'zecblock_api_route_requests_total{route="/a?b",method="GET",class="2xx"} 1',
                     'zecblock_api_route_requests_total{route="/x",method="DELETE",class="2xx"} 1',
                     'zecblock_api_route_duration_seconds{route="/x"} 1',
                     'zecblock_api_route_duration_seconds_bucket{route="/x",le="soon"} 1'):
            with self.subTest(line=line):
                self.assertFalse(host.valid_api_metrics(line + '\n'))

    def test_api_metrics_stale_copy_removed_when_source_gone(self):
        with tempfile.TemporaryDirectory() as d:
            host.write_atomic(d, 'zecblock_api.prom', 'zecblock_api_requests_total 1\n')
            m = host.Metrics()
            host.relay_api_metrics(m, os.path.join(d, 'missing.prom'), d)
            self.assertFalse(os.path.exists(os.path.join(d, 'zecblock_api.prom')))
            self.assertNotIn('zecblock_api_metrics_relay_ok', m.render())


INDEXER_SHOW = '''Id=cipherscan-rust.service
ExecStart={ path=/usr/bin/flock ; argv[]=/usr/bin/flock -n /run/cipherscan-indexer.lock BIN_LIVE live ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }
Environment=
EnvironmentFiles=/etc/live.env (ignore_errors=no)
WorkingDirectory=/root/cipherscan-rust

Id=cipherscan-orphan-collector.service
ExecStart={ path=BIN_COLLECTOR ; argv[]=BIN_COLLECTOR orphan-collect --journal /var/lib/cipherscan-orphan-collector --observer local-node ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }
Environment=TOKIO_WORKER_THREADS=2
EnvironmentFiles=/etc/collector.env (ignore_errors=no)
WorkingDirectory=/var/lib/cipherscan-orphan-collector

Id=cipherscan-observer-orphan-archive.service
ExecStart={ path=BIN_MISSING ; argv[]=BIN_MISSING archive-observer-orphans --watch ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }
Environment=
EnvironmentFiles=
WorkingDirectory=
'''
INDEXER_LIST = ('cipherscan-rust.service loaded active running Indexer\n'
                'cipherscan-orphan-collector.service loaded inactive dead Collector\n'
                'cipherscan-observer-orphan-archive.service loaded active running Archive\n')
ENV_FILES = {
    '/etc/live.env': 'DATABASE_URL=postgresql://user:secret@127.0.0.1/db\nNETWORK="mainnet"\n',
    '/etc/collector.env': 'DATABASE_URL="postgresql://zecblock_capture:secret@127.0.0.1/db"\nNETWORK=testnet\n',
}


class IndexerArtifactTests(unittest.TestCase):
    def fixture(self, d):
        live = os.path.join(d, 'cipherscan-rust-main-abc', 'cipherscan-indexer')
        coll = os.path.join(d, 'cipherscan-orphan-collector', 'cipherscan-indexer')
        for path, body in ((live, b'live build'), (coll, b'collector build')):
            os.makedirs(os.path.dirname(path))
            with open(path, 'wb') as f:
                f.write(body)
        show = (INDEXER_SHOW.replace('BIN_LIVE', live).replace('BIN_COLLECTOR', coll)
                .replace('BIN_MISSING', os.path.join(d, 'missing', 'cipherscan-indexer')))

        def runner(cmd):
            return Result(0, INDEXER_LIST if cmd[1] == 'list-units' else show)

        def reader(path, limit):
            if path not in ENV_FILES:
                raise FileNotFoundError(path)
            return ENV_FILES[path]
        return live, coll, runner, reader

    def test_network_mirrors_indexer_config(self):
        self.assertEqual(host.indexer_network('cipherscan-rust.service', {}), 'mainnet')
        self.assertEqual(host.indexer_network('cipherscan-rust-testnet.service', {}), 'testnet')
        self.assertEqual(host.indexer_network('cipherscan-rust.service', {'NETWORK': 'Testnet'}), 'testnet')
        self.assertEqual(host.indexer_network('cipherscan-rust-testnet.service', {'NETWORK': 'mainnet'}), 'mainnet')
        self.assertEqual(host.indexer_network('x.service', {'NETWORK': 'bogus'}), 'mainnet')
        self.assertEqual(host.indexer_network('x.service', {'ZEBRA_STATE_PATH': '/root/.cache/zebra/state/v27/testnet'}),
                         'testnet')
        self.assertEqual(host.indexer_network('cipherscan-crosslink.service', {'NETWORK': 'testnet'}), 'crosslink')

    def test_unit_environment_keeps_only_network_keys(self):
        block = {'Environment': ['TOKIO_WORKER_THREADS=2 "NETWORK=regtest"'],
                 'EnvironmentFiles': ['/etc/collector.env (ignore_errors=no)'],
                 'WorkingDirectory': ['/srv']}
        env = host.unit_environment(block, lambda p, n: ENV_FILES[p] if p in ENV_FILES else 'NETWORK=mainnet\n')
        self.assertEqual(env, {'NETWORK': 'testnet'})  # EnvironmentFile wins over Environment and .env
        env = host.unit_environment({'Environment': ['NETWORK=regtest']}, lambda p, n: '')
        self.assertEqual(env, {'NETWORK': 'regtest'})

    def test_collect_exports_fingerprints_and_survives_unreadable_unit(self):
        with tempfile.TemporaryDirectory() as d:
            live, coll, runner, reader = self.fixture(d)
            cache = os.path.join(d, 'state', 'cache.json')
            m = host.Metrics()
            host.collect_indexer_artifacts(m, runner=runner, cache_path=cache, env_reader=reader)
            text = m.render()
            live_sha = hashlib.sha256(b'live build').hexdigest()[:12]
            coll_sha = hashlib.sha256(b'collector build').hexdigest()[:12]
            self.assertIn(f'zecblock_indexer_artifact_info{{command="live",network="mainnet",path="{live}",'
                          f'sha256="{live_sha}",unit="cipherscan-rust.service"}} 1\n', text)
            self.assertIn(f'zecblock_indexer_artifact_info{{command="orphan-collect",network="testnet",path="{coll}",'
                          f'sha256="{coll_sha}",unit="cipherscan-orphan-collector.service"}} 1\n', text)
            self.assertIn('zecblock_indexer_unit_running{unit="cipherscan-orphan-collector.service"} 0\n', text)
            self.assertIn('zecblock_indexer_unit_running{unit="cipherscan-observer-orphan-archive.service"} 1\n', text)
            self.assertIn('zecblock_indexer_artifact_errors 1\n', text)
            self.assertIn('zecblock_indexer_artifact_discovery_ok 1\n', text)
            self.assertRegex(text, r'zecblock_indexer_artifact_mtime_seconds\{unit="cipherscan-rust.service"\} [0-9.]+\n')
            self.assertNotIn('secret', text)
            self.assertNotIn('DATABASE_URL', text)
            self.assertNotIn('secret', pathlib.Path(cache).read_text())

    def test_hash_cache_reused_until_file_changes(self):
        with tempfile.TemporaryDirectory() as d:
            live, coll, runner, reader = self.fixture(d)
            cache = os.path.join(d, 'cache.json')
            host.collect_indexer_artifacts(host.Metrics(), runner=runner, cache_path=cache, env_reader=reader)
            doc = json.loads(pathlib.Path(cache).read_text())
            self.assertEqual(sorted(doc), sorted([live, coll]))
            doc[live]['sha256'] = 'f' * 64  # a cache hit returns this instead of rehashing
            pathlib.Path(cache).write_text(json.dumps(doc))
            m = host.Metrics()
            host.collect_indexer_artifacts(m, runner=runner, cache_path=cache, env_reader=reader)
            self.assertIn('sha256="ffffffffffff"', m.render())
            with open(live, 'wb') as f:
                f.write(b'new live build!')  # size changes: rehash
            m = host.Metrics()
            host.collect_indexer_artifacts(m, runner=runner, cache_path=cache, env_reader=reader)
            self.assertIn('sha256="%s"' % hashlib.sha256(b'new live build!').hexdigest()[:12], m.render())

    def test_systemctl_failure_does_not_fail_the_run(self):
        m = host.Metrics()
        host.collect_indexer_artifacts(m, runner=lambda cmd: Result(1), cache_path='/nonexistent/cache.json')
        text = m.render()
        self.assertIn('zecblock_indexer_artifact_discovery_ok 0\n', text)
        self.assertIn('zecblock_indexer_artifact_errors 0\n', text)

        def boom(cmd):
            raise OSError('no systemctl')
        m = host.Metrics()
        host.collect_indexer_artifacts(m, runner=boom, cache_path='/nonexistent/cache.json')
        self.assertIn('zecblock_indexer_artifact_discovery_ok 0\n', m.render())

    def test_undecoded_counts_per_journal(self):
        with tempfile.TemporaryDirectory() as d:
            local = os.path.join(d, 'cipherscan-orphan-collector')
            remote = os.path.join(d, 'cipherscan-remote-collector')
            for path in (local, os.path.join(remote, 'partner'), os.path.join(remote, 'quiet')):
                os.makedirs(path)
            for name in ('a' * 64 + '.undecoded', 'b' * 64 + '.undecoded', 'c' * 64 + '.receipt',
                         'notahash.undecoded'):
                pathlib.Path(local, name).write_text('x')
            os.makedirs(os.path.join(local, 'd' * 64 + '.undecoded'))  # directories do not count
            pathlib.Path(remote, 'partner', 'e' * 64 + '.undecoded').write_text('x')
            pathlib.Path(remote, 'stray-file').write_text('x')
            m = host.Metrics()
            host.collect_undecoded(m, local=local, remote_root=remote)
            text = m.render()
            self.assertIn('zecblock_capture_undecoded_records{journal="cipherscan-orphan-collector"} 2\n', text)
            self.assertIn('zecblock_capture_undecoded_records{journal="partner"} 1\n', text)
            self.assertIn('zecblock_capture_undecoded_records{journal="quiet"} 0\n', text)
            self.assertNotIn('stray-file', text)
            self.assertIn('zecblock_capture_undecoded_scan_errors 0\n', text)

    def test_undecoded_skips_missing_journals(self):
        m = host.Metrics()
        host.collect_undecoded(m, local='/nonexistent/a', remote_root='/nonexistent/b')
        text = m.render()
        self.assertNotRegex(text, r'(?m)^zecblock_capture_undecoded_records\{')
        self.assertIn('zecblock_capture_undecoded_scan_errors 0\n', text)

    def test_textfile_unit_can_read_journals_and_keep_its_cache(self):
        unit = (ROOT / 'systemd/zecblock-host-textfile.service').read_text()
        self.assertRegex(unit, r'(?m)^CapabilityBoundingSet=.*\bCAP_DAC_READ_SEARCH\b')
        self.assertRegex(unit, r'(?m)^StateDirectory=zecblock-host-textfile$')
        self.assertTrue(host.ARTIFACT_CACHE.startswith('/var/lib/zecblock-host-textfile/'))


FULL_PROBE = {'observers': True, 'receipts': True, 'misses': True, 'coverage_042': True,
              'gossip': True, 'snapshots': True, 'census_version': True}


class WalletServerTests(unittest.TestCase):
    TIP = 3703428
    HEIGHTS = list(range(3703417, 3703427))

    @staticmethod
    def enabled(cmd):
        return Result(0, 'enabled\n') if cmd[-1] == 'lightwalletd.service' else Result(1, 'not-found\n')

    @staticmethod
    def frame(message):
        return b'\0' + len(message).to_bytes(4, 'big') + message

    def http(self, *, tip=TIP, blocks=HEIGHTS, status='0', scan=HEIGHTS):
        def reply(args, body):
            if args[-1].endswith('/GetLatestBlock'):
                return None if tip is None else ('grpc-status: 0\r\n', self.frame(b'\x08' + host.varint(tip)))
            if args[-1].endswith('/GetBlockRange'):
                a, b = (b'\x08' + host.varint(h) for h in (self.HEIGHTS[0], self.HEIGHTS[-1]))
                self.assertEqual(body, self.frame(b'\x0a' + bytes([len(a)]) + a + b'\x12' + bytes([len(b)]) + b))
                # proto version, height, a 32-byte hash: the shape of a compact block
                return f'grpc-status: {status}\r\n', b''.join(
                    self.frame(b'\x08\x01\x10' + host.varint(h) + b'\x1a\x20' + b'\x10' * 32) for h in blocks)
            self.assertEqual(json.loads(body), {'startHeight': self.HEIGHTS[0], 'endHeight': self.HEIGHTS[-1]})
            return None if scan is None else ('', json.dumps({'blocks': [{'height': str(h)} for h in scan]}).encode())
        return reply

    def values(self, **kw):
        m = host.Metrics()
        host.collect_wallet_server(m, runner=self.enabled, http=self.http(**kw))
        return dict(re.findall(r'^zecblock_(\w+)\{network="mainnet"\} (\d+)$', m.render(), re.M))

    def test_healthy(self):
        self.assertEqual(self.values(), {'wallet_server_up': '1', 'wallet_server_tip_height': str(self.TIP),
                                         'wallet_server_recent_blocks_ok': '1', 'inbox_scan_ok': '1'})

    def test_current_tip_with_failing_blocks(self):
        v = self.values(blocks=[], status='2', scan=None)
        self.assertEqual((v['wallet_server_up'], v['wallet_server_recent_blocks_ok'], v['inbox_scan_ok']), ('1', '0', '0'))

    def test_missing_or_wrong_blocks_fail(self):
        self.assertEqual(self.values(blocks=self.HEIGHTS[:-1])['wallet_server_recent_blocks_ok'], '0')
        self.assertEqual(self.values(blocks=self.HEIGHTS, status='13')['wallet_server_recent_blocks_ok'], '0')
        self.assertEqual(self.values(scan=self.HEIGHTS[1:])['inbox_scan_ok'], '0')

    def test_down(self):
        v = self.values(tip=None)
        self.assertEqual(v, {'wallet_server_up': '0', 'wallet_server_recent_blocks_ok': '0', 'inbox_scan_ok': '0'})

    def test_hosts_without_a_wallet_server_report_nothing(self):
        m = host.Metrics()
        host.collect_wallet_server(m, runner=lambda cmd: Result(1, 'disabled\n'), http=lambda *a: self.fail('called'))
        self.assertNotIn('wallet_server', m.render())


class CaptureExporterTests(unittest.TestCase):
    def test_query_only_references_probed_objects(self):
        q = capture.build_query({'observers': True})
        self.assertIn('block_capture_observers', q)
        for absent in ('coverage_since', 'block_capture_audit_misses', 'block_capture_receipts',
                       'topology_gossip_snapshots', 'node_snapshots'):
            self.assertNotIn(absent, q)
        self.assertIsNone(capture.build_query({}))
        full = capture.build_query(FULL_PROBE)
        for present in ('coverage_since', 'audit_canonical_missing', 'block_capture_audit_misses',
                        'topology_gossip_snapshots', 'census_version'):
            self.assertIn(present, full)

    def test_query_never_reads_ip_tables(self):
        full = capture.build_query(FULL_PROBE) + capture.PROBE_SQL
        for table in ('public.nodes ', 'nodes_crawl', 'topology_gossip_edges', 'pg_stat_activity'):
            self.assertNotIn(table, full)

    def test_render(self):
        doc = {
            'observers': [{'observer': 'do-nyc3', 'network': 'mainnet', 'stream_connected': True, 'gaps': 3,
                           'pending_records': 0, 'heartbeat_age': 4.5, 'collection_age': 100.0,
                           'last_gap_age': None, 'coverage_age': 3600.0, 'unobserved_ms': 1500,
                           'pending_bytes': 0, 'journal_max_bytes': 268435456, 'outage_age': 0,
                           'audit_age': 120.0, 'audit_ok': True, 'audit_fork_tips': 1, 'audit_fork_blocks': 2,
                           'audit_canonical_checked': 100, 'audit_canonical_missing': 0,
                           'misses_open': 0, 'misses_24h': 0, 'last_receipt_age': 60.0}],
            'gossip': [{'source': 'direct', 'age': 30.0, 'edges': 1200, 'truncated': False}],
            'snapshots': [{'census_version': 3, 'age': 600.0, 'active_nodes': 250}],
        }
        text = capture.render('mainnet', FULL_PROBE, doc, duration=0.01, now=1.0)
        obs = '{network="mainnet",observer="do-nyc3"}'
        for line in (f'zecblock_capture_observer_heartbeat_age_seconds{obs} 4.5',
                     f'zecblock_capture_observer_stream_connected{obs} 1',
                     f'zecblock_capture_observer_gaps_total{obs} 3',
                     f'zecblock_capture_observer_unobserved_seconds{obs} 1.5',
                     f'zecblock_capture_observer_audit_ok{obs} 1',
                     'zecblock_census_gossip_age_seconds{collector_source="direct",network="mainnet"} 30.0',
                     'zecblock_census_gossip_truncated{collector_source="direct",network="mainnet"} 0',
                     'zecblock_census_snapshot_age_seconds{census_version="3",network="mainnet"} 600.0',
                     'zecblock_capture_exporter_up{network="mainnet"} 1',
                     'zecblock_capture_schema_present{network="mainnet",object="migration_042_coverage"} 1'):
            self.assertIn(line + '\n', text)
        self.assertNotIn('last_gap_age_seconds{', text)

    def test_down_render(self):
        text = capture.render('testnet', None, None, up=False)
        self.assertIn('zecblock_capture_exporter_up{network="testnet"} 0\n', text)
        self.assertNotIn('zecblock_capture_schema_present{', text)


class AlertmanagerRenderTests(unittest.TestCase):
    TEMPLATE = (ROOT / 'alertmanager/alertmanager.yml.tmpl').read_text()

    def render(self, **kw):
        args = dict(chat_id='-100123', secrets_dir='/etc/zecblock-monitor',
                    templates_dir='/etc/zecblock-monitor/alertmanager', heartbeat=False)
        args.update(kw)
        return render_am.render(self.TEMPLATE, **args)

    def test_no_placeholder_left_and_chat_id_is_integer(self):
        out = self.render()
        self.assertNotIn('${', out)
        self.assertIn('chat_id: -100123\n', out)
        self.assertIn('bot_token_file: /etc/zecblock-monitor/telegram-bot-token', out)

    def test_heartbeat_toggle(self):
        off = self.render()
        self.assertNotIn('name: heartbeat', off)
        self.assertIn('receiver: blackhole', off)
        on = self.render(heartbeat=True)
        self.assertIn('name: heartbeat', on)
        self.assertIn('url_file: /etc/zecblock-monitor/heartbeat-url', on)
        self.assertNotIn('HEARTBEAT-', on)

    def test_grafana_host_settings_survive_reinstall(self):
        repo = (ROOT / 'grafana/grafana.ini').read_text()
        live = repo.replace('domain = localhost', 'domain = monitor.example.ts.net').replace(
            'root_url = http://localhost:3000/', 'root_url = https://monitor.example.ts.net/')
        merged = install.keep_grafana_host_settings(repo, live)
        self.assertIn('domain = monitor.example.ts.net\n', merged)
        self.assertIn('root_url = https://monitor.example.ts.net/\n', merged)
        self.assertIn('http_addr = 127.0.0.1\n', merged)
        self.assertEqual(install.keep_grafana_host_settings(repo, repo), repo)

    def test_rejects_bad_values(self):
        for bad in ('', '12a', '1; rm', '-'):
            with self.assertRaises(ValueError):
                self.render(chat_id=bad)
        with self.assertRaises(ValueError):
            self.render(secrets_dir='relative/path')

    def test_env_file_parsing(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / 'telegram.env'
            p.write_text('# comment\nTELEGRAM_CHAT_ID="-42"\nTELEGRAM_BOT_TOKEN=unused\n')
            self.assertEqual(render_am.read_env_file(p)['TELEGRAM_CHAT_ID'], '-42')
            p.write_text('not an assignment\n')
            with self.assertRaises(ValueError):
                render_am.read_env_file(p)


class InstallerTests(unittest.TestCase):
    def test_wg_ip_validation(self):
        self.assertEqual(install.validate_wg_ip('10.77.0.2'), '10.77.0.2')
        for bad in ('10.77.1.5', '10.77.0.0', '10.77.0.255', '10.77.0.10', '0.0.0.0'):
            with self.assertRaises(ValueError):
                install.validate_wg_ip(bad)

    def test_node_exporter_never_binds_wildcard(self):
        args = install.node_exporter_args('10.77.0.20:9100')
        self.assertIn('--web.listen-address=10.77.0.20:9100', args)
        self.assertNotIn('0.0.0.0', args)

    def test_versions_are_pinned(self):
        v = install.read_versions()
        for key in ('PROMETHEUS', 'ALERTMANAGER', 'GRAFANA'):
            self.assertRegex(v[f'{key}_SHA256'], r'^[0-9a-f]{64}$')
            self.assertTrue(v[f'{key}_URL'].startswith('https://'))
            self.assertIn(v[f'{key}_VERSION'], v[f'{key}_URL'])

    def test_dry_run_monitor_does_not_need_root(self):
        out = subprocess.run(['python3', str(ROOT / 'install.py'), 'host', '--wg-ip', '10.77.0.2', '--dry-run'],
                             capture_output=True, text=True, check=True).stdout
        self.assertIn('ufw allow in on wg0 from 10.77.0.10 to 10.77.0.2 port 9100', out)

    def test_everything_the_installer_starts_is_enabled_at_boot(self):
        # 2026-11-13: the observers rebooted for a kernel update and came back
        # without node_exporter, which the host install had only restarted.
        for mode in (['host', '--wg-ip', '10.77.0.2'], ['monitor']):
            out = subprocess.run(['python3', str(ROOT / 'install.py'), *mode, '--dry-run'],
                                 capture_output=True, text=True, check=True).stdout
            enabled, started = set(), set()
            for line in out.splitlines():
                words = line.split()
                if 'systemctl' not in words:
                    continue
                args = words[words.index('systemctl') + 1:]
                units = {a for a in args[1:] if not a.startswith('-')}
                if args[0] == 'enable':
                    enabled |= units
                    if '--now' in args:
                        started |= units
                elif args[0] in ('start', 'restart'):
                    started |= units
            self.assertTrue(started, mode)
            self.assertEqual(started - enabled, set(), f'{mode}: started but not enabled at boot')

    def test_textfile_runs_before_node_exporter_at_boot(self):
        # 2026-11-17: zecblock_host.prom persists across reboots, so node_exporter
        # served the pre-reboot reboot marker until the timer first ran.
        unit = (ROOT / 'systemd/zecblock-host-textfile.service').read_text()
        self.assertRegex(unit, r'(?m)^Before=prometheus-node-exporter\.service$')
        self.assertRegex(unit, r'(?m)^WantedBy=prometheus-node-exporter\.service$')
        self.assertNotRegex(unit, r'(?m)^(Requires|BindsTo|RequiredBy)=')
        for mode in (['host', '--wg-ip', '10.77.0.2'], ['monitor']):
            out = subprocess.run(['python3', str(ROOT / 'install.py'), *mode, '--dry-run'],
                                 capture_output=True, text=True, check=True).stdout
            lines = out.splitlines()
            enable = [i for i, l in enumerate(lines) if 'systemctl enable zecblock-host-textfile.service' in l]
            starts = [i for i, l in enumerate(lines)
                      if 'systemctl' in l and 'prometheus-node-exporter' in l and re.search(r' (restart|--now) ', l)]
            self.assertTrue(enable, mode)
            self.assertTrue(starts, mode)
            self.assertLess(enable[0], starts[0], mode)

    def test_cloud_init_enables_what_it_restarts(self):
        text = (ROOT / 'cloud-init/monitor.yaml').read_text()
        restarted = set(re.findall(r'\[systemctl, restart, ([\w@.-]+)\]', text)) - {'ssh'}
        enabled = set(re.findall(r'\[systemctl, enable, (?:--now, )?([\w@.-]+)\]', text))
        self.assertTrue(restarted)
        self.assertEqual(restarted - enabled, set())


def kit_files():
    return [p for p in ROOT.rglob('*') if p.is_file() and '__pycache__' not in p.parts]


class ConsistencyTests(unittest.TestCase):
    RULES = (ROOT / 'prometheus/rules/fleet.rules.yml').read_text()
    DASHBOARD = json.loads((ROOT / 'grafana/dashboards/zecblock-fleet.json').read_text())
    EXPORTER_SOURCES = ((ROOT / 'exporters/zecblock-host-textfile.py').read_text()
                        + (ROOT / 'exporters/zecblock-capture-exporter.py').read_text()
                        + (ROOT / 'exporters/zecblock-pg-exporter.py').read_text()
                        + (ROOT.parent / 'health-alert-metrics.py').read_text())
    # Written by the explorer repository's server/deploy/check-ops-health.sh and
    # (API traffic, relayed by zecblock-host-textfile) server/api/abuse-guards.js.
    EXTERNAL_METRICS = {'zecblock_ops_check_ok', 'zecblock_ops_health_last_run_timestamp_seconds',
                        'zecblock_api_last_minute_requests', 'zecblock_api_rejected_total',
                        'zecblock_api_metrics_updated_seconds',
                        'zecblock_near_key_expiry_timestamp_seconds'}

    def exported(self, name):
        if name in self.EXTERNAL_METRICS or name in self.EXPORTER_SOURCES:
            return True
        if name.startswith('zecblock_capture_observer_'):
            suffix = name[len('zecblock_capture_observer_'):]
            return any(m[1] == suffix for m in capture.OBSERVER_METRICS)
        return False

    def test_every_zecblock_metric_used_is_exported(self):
        exprs = self.RULES + json.dumps(self.DASHBOARD)
        used = set(re.findall(r'\bzecblock_[a-z0-9_]+\b(?!\.prom)', exprs))
        self.assertTrue(used)
        missing = sorted(n for n in used if not self.exported(n))
        self.assertEqual(missing, [])

    def test_recorded_series_used_are_defined(self):
        recorded = set(re.findall(r'record: (zecblock:[a-z_]+)', self.RULES))
        used = set(re.findall(r'zecblock:[a-z_]+', self.RULES + json.dumps(self.DASHBOARD)))
        self.assertEqual(used - recorded, set())

    def test_alerts_have_severity_and_summary(self):
        blocks = re.split(r'\n      - alert: ', self.RULES)[1:]
        names = [b.split('\n', 1)[0] for b in blocks]
        self.assertEqual(len(names), len(set(names)))
        for name, block in zip(names, blocks):
            with self.subTest(alert=name):
                self.assertRegex(block, r'labels: \{severity: (critical|warning|info|none)\}')
                self.assertIn('summary:', block)

    def test_reboot_alerts_ignore_textfile_older_than_boot(self):
        blocks = dict((b.split('\n', 1)[0], b) for b in re.split(r'\n      - alert: ', self.RULES)[1:])
        gated = [n for n, b in blocks.items() if 'zecblock_reboot_required' in b.split('annotations:')[0]]
        self.assertEqual(sorted(gated), ['RebootPending', 'RebootPendingStale'])
        for name in gated:
            with self.subTest(alert=name):
                self.assertIn('node_boot_time_seconds', blocks[name])
                self.assertIn('zecblock_host\\\\.prom', blocks[name])

    def test_promtool_tests_reference_real_alerts(self):
        tests = (ROOT / 'prometheus/tests/fleet.test.yml').read_text()
        alerts = set(re.findall(r'- alert: (\w+)', self.RULES))
        tested = set(re.findall(r'alertname: (\w+)', tests))
        self.assertTrue(tested)
        self.assertEqual(tested - alerts, set())

    def test_targets_are_wireguard_only_and_unique(self):
        net = ipaddress.ip_network('10.77.0.0/24')
        hosts = {}
        for name in ('node', 'zakura'):
            text = (ROOT / f'prometheus/targets/{name}.yml').read_text()
            # Commented-out (not yet live) targets are validated too: they are the plan.
            entries = re.findall(r"targets: \['([0-9.]+):(\d+)'\]\n#?\s+labels: \{host: ([a-z0-9-]+),", text)
            self.assertTrue(entries)
            seen = set()
            for ip, port, h in entries:
                self.assertIn(ipaddress.ip_address(ip), net)
                self.assertNotEqual(ip, '10.77.0.10')
                self.assertNotIn(h, seen)
                seen.add(h)
                hosts.setdefault(h, set()).add(ip)
        for h, ips in hosts.items():
            self.assertEqual(len(ips), 1, f'{h} has different wg addresses across target files')

    def test_no_public_ipv4_or_secrets_in_kit(self):
        allowed = {ipaddress.ip_network(n) for n in ('10.77.0.0/24', '127.0.0.0/8', '0.0.0.0/32', '169.254.0.0/16')}
        for path in kit_files():
            text = path.read_text(errors='replace')
            for ip in re.findall(r'(?<![\d.])(\d{1,3}(?:\.\d{1,3}){3})(?![\d.])', text):
                try:
                    addr = ipaddress.ip_address(ip)
                except ValueError:
                    continue
                with self.subTest(path=str(path.relative_to(ROOT)), ip=ip):
                    self.assertTrue(any(addr in n for n in allowed), 'public address in public repo')
            with self.subTest(path=str(path.relative_to(ROOT))):
                for pattern in (r'\b\d{8,10}:[A-Za-z0-9_-]{30,}\b',            # Telegram bot token
                                r'(?i)(password|passwd)\s*=\s*[^\s<]\S{5,}'):  # literal password, not <placeholder>
                    found = re.search(pattern, text)
                    self.assertIsNone(found, found and found.group(0)[:12] + '...')

    def test_services_listen_on_loopback_or_wg(self):
        units = ''.join(p.read_text() for p in (ROOT / 'systemd').iterdir())
        for addr in re.findall(r'listen-address=([^\s\\]*)', units):
            if addr:
                self.assertTrue(addr.startswith('127.0.0.1:'), addr)
        self.assertIn('http_addr = 127.0.0.1', (ROOT / 'grafana/grafana.ini').read_text())

    def test_dashboard_panels_have_unique_ids_and_datasource(self):
        ids = [p['id'] for p in self.DASHBOARD['panels']]
        self.assertEqual(len(ids), len(set(ids)))
        for p in self.DASHBOARD['panels']:
            for t in p.get('targets', []):
                self.assertEqual(t['datasource']['uid'], 'zecblock-prometheus')


if __name__ == '__main__':
    unittest.main()

"""Tests for deploy-indexer-artifact.py and the matching discovery in zecblock-host-textfile.py.

Pure functions and temporary files only: no systemd, no root.
"""
import contextlib
import hashlib
import importlib.util
import io
import os
import pathlib
import stat
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


deploy = load('deploy_indexer_artifact', HERE / 'deploy-indexer-artifact.py')
exporter = load('zecblock_host_textfile_for_artifacts', HERE / 'monitoring/exporters/zecblock-host-textfile.py')

LIVE = '/root/cipherscan-rust-main-0123abc/cipherscan-indexer'
ORPHAN = '/opt/cipherscan-orphan-collector/cipherscan-indexer'
REMOTE = '/opt/cipherscan-remote-collector/cipherscan-indexer'
ARCHIVE = '/opt/cipherscan-observer-orphan-archive/cipherscan-indexer'


def exec_start(argv, pid=0):
    return (f'ExecStart={{ path={argv.split()[0]} ; argv[]={argv} ; ignore_errors=no ; '
            f'start_time=[Wed 2026-12-17 10:00:00 UTC] ; stop_time=[n/a] ; pid={pid} ; code=(null) ; status=0/0 }}')


LIST_UNITS = '\n'.join([
    'cipherscan-observer-orphan-archive.service loaded active   running ZecBlock observer-only orphan block archive',
    'cipherscan-orphan-collector.service        loaded active   running ZecBlock continuous competing-block collector',
    '● cipherscan-remote-collector@partner.service loaded failed failed ZecBlock remote-node competing-block collector (partner)',
    'cipherscan-remote-collector@other.service  loaded inactive dead    ZecBlock remote-node competing-block collector (other)',
    'cipherscan-rust-health.service             loaded inactive dead    CipherScan indexer health check',
    'cipherscan-rust.service                    loaded active   running CipherScan Rust Indexer (Mainnet)',
    'cipherscan-gone.service                    not-found inactive dead cipherscan-gone.service',
]) + '\n'

SHOW = '\n\n'.join([
    '\n'.join(['Id=cipherscan-observer-orphan-archive.service',
               exec_start(f'{ARCHIVE} archive-observer-orphans --watch --interval 60 --limit 50'),
               'Environment=TOKIO_WORKER_THREADS=1',
               'EnvironmentFiles=/etc/cipherscan/observer-orphan-archive.env (ignore_errors=no)',
               'WorkingDirectory=']),
    '\n'.join(['Id=cipherscan-orphan-collector.service',
               exec_start(f'{ORPHAN} orphan-collect --journal /var/lib/cipherscan-orphan-collector --observer local-node'),
               'Environment=TOKIO_WORKER_THREADS=2',
               'EnvironmentFiles=/etc/cipherscan/orphan-collector.env (ignore_errors=no)',
               'WorkingDirectory=/var/lib/cipherscan-orphan-collector']),
    '\n'.join(['Id=cipherscan-remote-collector@partner.service',
               exec_start(f'{REMOTE} orphan-collect --journal /var/lib/cipherscan-remote-collector/partner --observer ${{OBSERVER}}'),
               'Environment=TOKIO_WORKER_THREADS=2',
               'EnvironmentFiles=/etc/cipherscan/remote/partner.env (ignore_errors=no)',
               'WorkingDirectory=/var/lib/cipherscan-remote-collector/partner']),
    '\n'.join(['Id=cipherscan-remote-collector@other.service',
               exec_start(f'{REMOTE} orphan-collect --journal /var/lib/cipherscan-remote-collector/other --observer ${{OBSERVER}}'),
               'Environment=TOKIO_WORKER_THREADS=2',
               'EnvironmentFiles=/etc/cipherscan/remote/other.env (ignore_errors=no)',
               'WorkingDirectory=/var/lib/cipherscan-remote-collector/other']),
    '\n'.join(['Id=cipherscan-rust-health.service',
               exec_start('/root/cipherscan-rust/deploy/check-indexer-health.sh'),
               'Environment=INDEXER_SERVICE_NAME=cipherscan-rust.service',
               'EnvironmentFiles=/root/cipherscan-rust/.env (ignore_errors=no)',
               'WorkingDirectory=/root/cipherscan-rust']),
    '\n'.join(['Id=cipherscan-rust.service',
               exec_start(f'/usr/bin/flock -n /run/cipherscan-indexer.lock {LIVE} live', pid=1234),
               'Environment=',
               'EnvironmentFiles=/root/cipherscan-rust/.env (ignore_errors=no)',
               'WorkingDirectory=/root/cipherscan-rust']),
]) + '\n'


class Result:
    def __init__(self, returncode, stdout=''):
        self.returncode, self.stdout = returncode, stdout


def fake_systemctl(list_units=LIST_UNITS, show=SHOW, fail=None):
    calls = []

    def runner(cmd):
        calls.append(cmd)
        if cmd[:2] == ['systemctl', 'list-units']:
            return Result(1 if fail == 'list' else 0, list_units)
        if cmd[:2] == ['systemctl', 'show']:
            return Result(1 if fail == 'show' else 0, show)
        raise AssertionError(cmd)
    runner.calls = calls
    return runner


EXPECTED_UNITS = [
    ('cipherscan-observer-orphan-archive.service', 'active', ARCHIVE, 'archive-observer-orphans'),
    ('cipherscan-orphan-collector.service', 'active', ORPHAN, 'orphan-collect'),
    ('cipherscan-remote-collector@partner.service', 'failed', REMOTE, 'orphan-collect'),
    ('cipherscan-remote-collector@other.service', 'inactive', REMOTE, 'orphan-collect'),
    ('cipherscan-rust.service', 'active', LIVE, 'live'),
]


class ParsingTests(unittest.TestCase):
    def test_list_units_keeps_loaded_units_and_strips_failure_marker(self):
        for mod in (deploy, exporter):
            with self.subTest(module=mod.__name__):
                units = mod.parse_list_units(LIST_UNITS)
                self.assertIn(('cipherscan-remote-collector@partner.service', 'loaded', 'failed', 'failed'), units)
                self.assertIn(('cipherscan-gone.service', 'not-found', 'inactive', 'dead'), units)
                self.assertEqual(len(units), 7)
                self.assertEqual(mod.parse_list_units('garbage line\n\n'), [])

    def test_indexer_invocation_looks_through_wrappers(self):
        cases = {
            f'/usr/bin/flock -n /run/cipherscan-indexer.lock {LIVE} live': (LIVE, 'live'),
            f'{ORPHAN} orphan-collect --journal /x': (ORPHAN, 'orphan-collect'),
            f'/usr/bin/env RUST_LOG=info /usr/bin/nice -n 10 {ARCHIVE} --verbose archive-observer-orphans':
                (ARCHIVE, 'archive-observer-orphans'),
            f'{ORPHAN}': (ORPHAN, 'unknown'),
            f'{ORPHAN} ${{OBSERVER}}': (ORPHAN, 'unknown'),
            '/usr/local/bin/zakurad -c /etc/zakura.toml': None,
            'cipherscan-indexer live': None,                       # relative: not resolvable here
            '/opt/x/cipherscan-indexer-old live': None,
            '/root/cipherscan-rust/deploy/check-indexer-health.sh': None,
        }
        for mod in (deploy, exporter):
            for argv, want in cases.items():
                with self.subTest(module=mod.__name__, argv=argv):
                    self.assertEqual(mod.indexer_invocation(argv.split()), want)

    def test_exec_argvs_reads_every_entry(self):
        values = [exec_start('/bin/sleep 20'), exec_start(f'{ORPHAN} orphan-collect')]
        for mod in (deploy, exporter):
            self.assertEqual(mod.exec_argvs(values), [['/bin/sleep', '20'], [ORPHAN, 'orphan-collect']])
            self.assertEqual(mod.exec_argvs(['']), [])

    def test_parse_show_splits_blocks_by_unit(self):
        for mod in (deploy, exporter):
            blocks = mod.parse_show(SHOW)
            self.assertEqual([b['Id'][0] for b in blocks],
                             ['cipherscan-observer-orphan-archive.service', 'cipherscan-orphan-collector.service',
                              'cipherscan-remote-collector@partner.service', 'cipherscan-remote-collector@other.service',
                              'cipherscan-rust-health.service', 'cipherscan-rust.service'])

    def test_discovery_matches_in_both_scripts(self):
        got_deploy = [(u['unit'], u['active'], u['path'], u['command']) for u in deploy.discover(fake_systemctl())]
        got_export = [(u['unit'], u['active'], u['path'], u['command'])
                      for u in exporter.discover_indexer_units(fake_systemctl())]
        self.assertEqual(got_deploy, EXPECTED_UNITS)
        self.assertEqual(got_export, EXPECTED_UNITS)

    def test_discovery_only_shows_loaded_units(self):
        runner = fake_systemctl()
        deploy.discover(runner)
        show = next(c for c in runner.calls if c[1] == 'show')
        self.assertNotIn('cipherscan-gone.service', show)
        self.assertEqual(deploy.discover(fake_systemctl(list_units='')), [])

    def test_systemctl_failure_is_reported(self):
        with self.assertRaises(deploy.Refused):
            deploy.discover(fake_systemctl(fail='list'))
        with self.assertRaises(ValueError):
            exporter.discover_indexer_units(fake_systemctl(fail='show'))


class PlanTests(unittest.TestCase):
    NEW = 'a' * 64
    OLD = 'b' * 64

    def units(self):
        return [dict(zip(('unit', 'active', 'path', 'command'), u)) for u in EXPECTED_UNITS]

    def test_classify(self):
        self.assertEqual(deploy.classify(ORPHAN), 'install')
        self.assertEqual(deploy.classify(LIVE), 'live')
        for bad in ('/root/cipherscan-rust/target/release/cipherscan-indexer', '/usr/local/bin/cipherscan-indexer',
                    '/opt/cipherscan-x/../../usr/bin/cipherscan-indexer', '/opt/cipherscan-x//cipherscan-indexer',
                    '/opt/other/cipherscan-indexer', '/opt/cipherscan-x/cipherscan-indexer.real'):
            with self.subTest(path=bad):
                self.assertEqual(deploy.classify(bad), 'refuse')

    def test_plan_groups_by_path_and_never_writes_the_live_binary(self):
        current = {ARCHIVE: self.NEW, ORPHAN: self.OLD, REMOTE: self.OLD, LIVE: self.OLD}
        paths, refusals = deploy.plan(self.units(), current, self.NEW)
        self.assertEqual(refusals, [])
        by = {p['path']: p for p in paths}
        self.assertEqual(sorted(by), sorted([ARCHIVE, ORPHAN, REMOTE, LIVE]))
        self.assertFalse(by[ARCHIVE]['write'])      # already the target build
        self.assertTrue(by[ORPHAN]['write'])
        self.assertTrue(by[REMOTE]['write'])
        self.assertEqual([u['unit'] for u in by[REMOTE]['units']],
                         ['cipherscan-remote-collector@partner.service', 'cipherscan-remote-collector@other.service'])
        self.assertEqual(by[LIVE]['kind'], 'live')
        self.assertFalse(by[LIVE]['write'])

    def test_plan_is_idempotent(self):
        current = {p: self.NEW for p in (ARCHIVE, ORPHAN, REMOTE, LIVE)}
        paths, _ = deploy.plan(self.units(), current, self.NEW)
        self.assertFalse(any(p['write'] for p in paths))

    def test_plan_refuses_unexpected_paths(self):
        units = self.units() + [{'unit': 'cipherscan-rust-testnet.service', 'active': 'active',
                                 'path': '/root/cipherscan-rust/target/release/cipherscan-indexer', 'command': 'live'}]
        _, refusals = deploy.plan(units, {}, self.NEW)
        self.assertEqual(len(refusals), 1)
        self.assertIn('cipherscan-rust-testnet.service', refusals[0])

    def test_missing_binary_is_installed_without_backup_name(self):
        paths, _ = deploy.plan(self.units()[:1], {ARCHIVE: None}, self.NEW)
        self.assertTrue(paths[0]['write'])
        self.assertEqual(deploy.backup_path(ORPHAN, self.OLD), ORPHAN + '.before-' + 'b' * 12)


class InstallFileTests(unittest.TestCase):
    def test_atomic_install_keeps_backup(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'cipherscan-indexer')
            pathlib.Path(path).write_bytes(b'\x7fELF old build')
            artifact = os.path.join(d, 'artifact')
            pathlib.Path(artifact).write_bytes(b'\x7fELF new build')
            old = hashlib.sha256(b'\x7fELF old build').hexdigest()
            new = hashlib.sha256(b'\x7fELF new build').hexdigest()
            backup = deploy.install_file(artifact, path, old, new)
            self.assertEqual(backup, path + '.before-' + old[:12])
            self.assertEqual(pathlib.Path(backup).read_bytes(), b'\x7fELF old build')
            self.assertEqual(pathlib.Path(path).read_bytes(), b'\x7fELF new build')
            self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o755)
            self.assertEqual(sorted(os.listdir(d)), sorted(['artifact', 'cipherscan-indexer', os.path.basename(backup)]))

    def test_hash_mismatch_leaves_old_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'cipherscan-indexer')
            pathlib.Path(path).write_bytes(b'old')
            artifact = os.path.join(d, 'artifact')
            pathlib.Path(artifact).write_bytes(b'new')
            with self.assertRaises(RuntimeError):
                deploy.install_file(artifact, path, hashlib.sha256(b'old').hexdigest(), 'c' * 64)
            self.assertEqual(pathlib.Path(path).read_bytes(), b'old')
            self.assertFalse([n for n in os.listdir(d) if n.startswith('.cipherscan-indexer.')])

    def test_main_refuses_bad_artifacts_before_touching_systemd(self):
        with tempfile.TemporaryDirectory() as d, contextlib.redirect_stderr(io.StringIO()):
            artifact = os.path.join(d, 'artifact')
            pathlib.Path(artifact).write_bytes(b'#!/bin/sh\n')
            self.assertEqual(deploy.main(['--artifact', artifact, '--sha256', 'x', '--dry-run']), 2)
            self.assertEqual(deploy.main(['--artifact', artifact, '--sha256',
                                          hashlib.sha256(b'#!/bin/sh\n').hexdigest(), '--dry-run']), 2)
            pathlib.Path(artifact).write_bytes(b'\x7fELF')
            self.assertEqual(deploy.main(['--artifact', artifact, '--sha256', 'd' * 64, '--dry-run']), 2)


class RestartVerifyTest(unittest.TestCase):
    def check(self, before, after):
        states = iter([after])
        calls = []
        orig = (deploy.unit_state, deploy.run, deploy.time.sleep)
        deploy.unit_state = lambda unit: next(states)
        deploy.run = lambda cmd, **kw: calls.append(cmd)
        deploy.time.sleep = lambda s: None
        try:
            return deploy.restart_and_verify(['u.service'], 0)['u.service'], calls
        finally:
            deploy.unit_state, deploy.run, deploy.time.sleep = orig

    def test_unit_that_crashed_before_the_restart_is_healthy_after_it(self):
        # systemd resets NRestarts on an explicit restart.
        (ok, detail), calls = self.check('4', {'ActiveState': 'active', 'SubState': 'running', 'NRestarts': '0'})
        self.assertTrue(ok, detail)
        self.assertEqual(calls, [['systemctl', 'restart', '--no-block', 'u.service']])

    def test_crash_loop_after_the_restart_fails(self):
        (ok, _), _ = self.check('0', {'ActiveState': 'active', 'SubState': 'running', 'NRestarts': '2'})
        self.assertFalse(ok)

    def test_not_running_fails(self):
        (ok, detail), _ = self.check('0', {'ActiveState': 'activating', 'SubState': 'auto-restart', 'NRestarts': '0'})
        self.assertFalse(ok)
        self.assertEqual(detail, 'activating/auto-restart')


if __name__ == '__main__':
    unittest.main()

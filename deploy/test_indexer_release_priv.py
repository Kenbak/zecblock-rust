"""Run deploy/priv/zecblock-indexer-deploy-priv against synthetic hosts.

The helper is the only root code the CI deploy user can reach, so these tests
drive the exact file with its fixed paths moved into a temporary directory and
systemd, PostgreSQL, git, runuser and flock replaced by small fakes.
"""
import fcntl
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from pathlib import Path

HERE = Path(__file__).parent
HELPER = HERE / "priv" / "zecblock-indexer-deploy-priv"
INSTALL = HERE / "priv" / "install.sh"
SHA = "a" * 40
OTHER_SHA = "b" * 40
OLD_SHA = "c" * 40
RELEASE_ID = "123-1"
LOCK_CMD = "/usr/bin/flock -n /run/cipherscan-indexer.lock"


def elf(marker, machine=b"\x3e\x00", elf_type=b"\x03\x00"):
    header = b"\x7fELF\x02\x01\x01" + b"\x00" * 9 + elf_type + machine
    return header + b"\x00" * 64 + marker.encode()


def dropin(release_dir):
    return ("# Managed by zecblock-indexer-deploy-priv. Release changes go through it.\n"
            f"[Service]\nExecStart=\nExecStart={LOCK_CMD} {release_dir}/cipherscan-indexer live\n")


class Host:
    def __init__(self, base, role):
        self.role = role
        self.base = Path(base) / role
        self.root = self.base / "checkout"
        (self.root / "deploy").mkdir(parents=True)
        (self.root / ".git").mkdir()
        (self.root / "schema").mkdir()
        for path in [self.root, self.root / ".git", self.root / "deploy", self.root / "schema"]:
            path.chmod(0o755)
        (self.root / "deploy/cipherscan-rust.service").write_text("candidate unit\n")
        self.env_file = self.root / ".env"
        self.env_file.write_text("DATABASE_URL=postgres://writer:secret@localhost:5432/cipherscan?sslmode=disable\n")
        self.env_file.chmod(0o600)
        self.head = self.root / ".mock-head"
        self.head.write_text(OLD_SHA + "\n")
        self.migrations_log = self.base / "migrations.log"
        migrations = self.root / "deploy/apply-migrations.sh"
        migrations.write_text(
            "printf '%s %s %s\\n' \"$DATABASE_URL\" \"${MIGRATIONS_AS_POSTGRES:-}\" \"$(pwd)\" >> "
            + str(self.migrations_log) + "\n")
        self.systemd = self.base / "systemd"
        self.dropin_dir = self.systemd / "cipherscan-rust.service.d"
        self.dropin_dir.mkdir(parents=True)
        self.unit = self.systemd / "cipherscan-rust.service"
        self.unit.write_text("original unit " + role + "\n")
        self.prefix = str(self.base / "releases" / "cipherscan-rust-main-")
        (self.base / "releases").mkdir()
        self.old_release = Path(self.prefix + "ccccccc")
        self.old_release.mkdir()
        (self.old_release / "cipherscan-indexer").write_bytes(elf("old"))
        (self.old_release / "cipherscan-indexer").chmod(0o755)
        self.new_release = Path(self.prefix + SHA[:7])
        self.dropin = self.dropin_dir / "zz-zecblock-release.conf"
        self.dropin.write_text(dropin(self.old_release))
        self.loaded = self.base / "loaded-exec"
        self.loaded.write_text(f"{LOCK_CMD} {self.old_release}/cipherscan-indexer live")
        self.staging = self.base / "staging"
        self.staging.mkdir()
        self.artifact = elf("candidate")
        self.artifact_sha = hashlib.sha256(self.artifact).hexdigest()
        self.staged = self.staging / ("cipherscan-indexer-" + RELEASE_ID)
        self.staged.write_bytes(self.artifact)
        self.config = self.base / "indexer-deploy.env"
        self.config.write_text(f"ROLE={role}\nREPO_URL=https://github.com/owner/repo.git\n")
        self.lock = self.base / "transaction.lock"
        self.writer_lock = self.base / "writer.lock"
        self.state = self.root / ".deploy-releases" / RELEASE_ID
        self.calls = self.base / "systemctl.log"
        self.calls.touch()
        self.git_log = self.base / "git.log"
        self.git_log.touch()
        self.runuser_log = self.base / "runuser.log"
        self.runuser_log.touch()
        self.bin = self.base / "commands"
        self.bin.mkdir()
        self.script = self.base / "helper"
        self.script.write_text(self.patched_helper())
        self.env = dict(os.environ, MOCK_CALLS=str(self.calls), MOCK_GIT=str(self.git_log),
                        MOCK_RUNUSER=str(self.runuser_log), MOCK_REMOTE_SHA=SHA,
                        MOCK_ROOT=str(self.root), MOCK_LOADED=str(self.loaded),
                        MOCK_DROPIN=str(self.dropin),
                        MOCK_RECOVERY="f" if role == "primary" else "t",
                        MOCK_ACTIVE="active" if role == "primary" else "inactive",
                        MOCK_ENABLED="enabled" if role == "primary" else "disabled",
                        REAL_CP=shutil.which("cp"), REAL_MV=shutil.which("mv"),
                        REAL_INSTALL=shutil.which("install"), MOCK_PYTHON=sys.executable,
                        MOCK_HEALTH=str(self.bin / "health"), MOCK_LOGGER=str(self.base / "audit.log"),
                        MOCK_SYSTEMD_RUN=str(self.base / "systemd-run.log"), ZID_CLEAN="1")
        self.audit = self.base / "audit.log"
        self.make_commands()

    def patched_helper(self):
        text = HELPER.read_text()
        replacements = {
            "export PATH=/usr/sbin:/usr/bin:/sbin:/bin\n":
                f"export PATH={self.bin}:/usr/sbin:/usr/bin:/sbin:/bin\n",
            "CONFIG=/etc/zecblock/indexer-deploy.env\n": f"CONFIG={self.config}\n",
            "CHECKOUT=/root/cipherscan-rust\n": f"CHECKOUT={self.root}\n",
            "RELEASE_PREFIX=/root/cipherscan-rust-main-\n": f"RELEASE_PREFIX={self.prefix}\n",
            "SYSTEMD_DIR=/etc/systemd/system\n": f"SYSTEMD_DIR={self.systemd}\n",
            "STAGING_DIR=/var/lib/zecblock-deploy/indexer-staging\n": f"STAGING_DIR={self.staging}\n",
            "LOCK=/run/cipherscan-release-transaction.lock\n": f"LOCK={self.lock}\n",
            "WRITER_LOCK=/run/cipherscan-indexer.lock\n": f"WRITER_LOCK={self.writer_lock}\n",
            "WRITER_LOCK_WAIT=30\n": "WRITER_LOCK_WAIT=${MOCK_WRITER_LOCK_WAIT:-30}\n",
            "OWNER_UID=0\n": f"OWNER_UID={os.getuid()}\n",
            "MIN_FREE_KB=2097152\n": "MIN_FREE_KB=${MOCK_MIN_FREE_KB:-1}\n",
            "MAX_ARTIFACT_BYTES=268435456\n": "MAX_ARTIFACT_BYTES=${MOCK_MAX_BYTES:-268435456}\n",
        }
        for old, new in replacements.items():
            assert text.count(old) == 1, old
            text = text.replace(old, new)
        return text

    def command(self, name, body, interpreter="/bin/bash"):
        path = self.bin / name
        if interpreter == "/bin/bash":
            body = "set -euo pipefail\n" + textwrap.dedent(body)
        path.write_text("#!" + interpreter + "\n" + body)
        path.chmod(0o755)

    def make_commands(self):
        pause = self.base / "pause.py"
        pause.write_text(textwrap.dedent('''
            import pathlib, sys, time
            path = pathlib.Path(sys.argv[1])
            path.with_suffix(".entered").touch()
            deadline = time.monotonic() + 10
            while not path.with_suffix(".resume").exists():
                if time.monotonic() > deadline:
                    raise SystemExit("Test pause was not released")
                time.sleep(0.01)
        '''))
        self.env["MOCK_PAUSE_SCRIPT"] = str(pause)
        # macOS lacks util-linux flock; use the same inherited-FD OS lock.
        self.command("flock", textwrap.dedent('''
            import fcntl, os, pathlib, sys, time
            args = sys.argv[1:]
            if len(args) == 5 and args[:2] == ["-x", "-w"] and args[4] == "true":
                # Writer-lock wait: take and release the lock on the path.
                deadline = time.monotonic() + float(args[2])
                with open(args[3], "a") as lock:
                    while True:
                        try:
                            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            if time.monotonic() >= deadline:
                                raise SystemExit(1)
                            time.sleep(0.01)
                with open(os.environ["MOCK_CALLS"], "a") as calls:
                    calls.write("writer-lock " + args[3] + "\\n")
                raise SystemExit(0)
            assert args == ["-x", "-w", "120", "9"]
            deadline = time.monotonic() + float(os.environ.get("MOCK_LOCK_TIMEOUT", "120"))
            while True:
                try:
                    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    waiting = os.environ.get("MOCK_LOCK_WAITING")
                    if waiting:
                        pathlib.Path(waiting).touch()
                    if time.monotonic() >= deadline:
                        raise SystemExit(1)
                    time.sleep(0.01)
        '''), interpreter=sys.executable)
        self.command("sudo", '''
            [ "$1 $2" = "-u postgres" ] || exit 98
            case "$*" in
              *pg_is_in_recovery*) printf '%s\\n' "$MOCK_RECOVERY" ;;
              *) echo replication ;;
            esac
        ''')
        self.command("psql", "exit 99\n")
        self.command("logger", 'shift 2; printf "%s\\n" "$*" >> "$MOCK_LOGGER"\n')
        # coreutils timeout: honour the limit (MOCK_TIMEOUT shortens it).
        self.command("timeout", textwrap.dedent('''
            import os, subprocess, sys
            args = sys.argv[1:]
            assert args[:2] == ["-k", "5"], args
            limit = float(os.environ.get("MOCK_TIMEOUT", args[2]))
            child = subprocess.Popen(args[3:])
            try:
                sys.exit(child.wait(timeout=limit))
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                sys.exit(124)
        '''), interpreter=sys.executable)
        # A synthetic ELF header cannot run: systemd-run hands it to the health fake.
        self.command("systemd-run", '''
            printf '%s\\n' "$*" >> "$MOCK_SYSTEMD_RUN"
            while [ "${1#-}" != "$1" ]; do
              case "$1" in -p) shift 2 ;; *) shift ;; esac
            done
            exec "$MOCK_HEALTH" "$@"
        ''')
        # daemon-reload loads the last non-empty ExecStart of the managed drop-in.
        self.command("systemctl", '''
            printf '%s\\n' "$*" >> "$MOCK_CALLS"
            case "$1" in
              is-active)
                [ "${2:-}" = --quiet ] || printf '%s\\n' "$MOCK_ACTIVE"
                [ "$MOCK_ACTIVE" = active ] || exit 3 ;;
              is-enabled)
                printf '%s\\n' "$MOCK_ENABLED"
                [ "$MOCK_ENABLED" = enabled ] || exit 1 ;;
              show)
                printf '{ path=/usr/bin/flock ; argv[]=%s ; ignore_errors=no ; start_time=[n/a] }\\n' \\
                  "$(cat "$MOCK_LOADED")" ;;
              stop) ;;
              start)
                if [ -n "${MOCK_PAUSE_RESTART:-}" ]; then
                  "$MOCK_PYTHON" "$MOCK_PAUSE_SCRIPT" "$MOCK_PAUSE_RESTART"
                fi
                [ "${MOCK_RESTART_FAIL:-0}" != 1 ] ;;
              daemon-reload)
                sed -n 's/^ExecStart=\\(..*\\)$/\\1/p' "$MOCK_DROPIN" | tail -1 > "$MOCK_LOADED.new"
                mv "$MOCK_LOADED.new" "$MOCK_LOADED" ;;
              *) exit 90 ;;
            esac
        ''')
        self.command("journalctl", 'echo "journal line"\n')
        self.command("runuser", '''
            [ "$1 $2 $3" = "-u zecblock-deploy --" ] || exit 97
            shift 3
            printf '%s\\n' "$*" >> "$MOCK_RUNUSER"
            exec "$@"
        ''')
        self.command("git", '''
            if [ "$1" = -C ]; then cd "$2"; shift 2; fi
            printf '%s\\n' "$*" >> "$MOCK_GIT"
            env | grep -E '^(GIT_|PG)' | sort | sed 's/^/env /' >> "$MOCK_GIT" || true
            case "$1" in
              diff) [ "${MOCK_DIRTY:-0}" != 1 ] ;;
              fetch) [ "${MOCK_FETCH_FAIL:-0}" != 1 ] ;;
              status) if [ "${MOCK_UNTRACKED:-0}" = 1 ]; then echo '?? schema/migrations/999_x.sql'; fi ;;
              rev-parse)
                if [ "$2" = HEAD ]; then cat "$MOCK_ROOT/.mock-head";
                elif [ "$2" = FETCH_HEAD ]; then printf '%s\\n' "$MOCK_REMOTE_SHA";
                else exit 91; fi ;;
              reset)
                if [ -n "${MOCK_PAUSE_RESET:-}" ]; then
                  "$MOCK_PYTHON" "$MOCK_PAUSE_SCRIPT" "$MOCK_PAUSE_RESET"
                fi
                printf '%s\\n' "$4" > "$MOCK_ROOT/.mock-head"
                if [ "${MOCK_RESET_FAIL_ONCE:-0}" = 1 ] && [ ! -f "$MOCK_ROOT/.reset-failed" ]; then
                  touch "$MOCK_ROOT/.reset-failed"; exit 92
                fi ;;
              *) exit 93 ;;
            esac
        ''')
        self.command("install", '''
            for destination do :; done
            case "${MOCK_INSTALL_FAIL:-}:$destination" in
              binary:*cipherscan-indexer.candidate-*|unit:*cipherscan-rust.service.candidate-*|dropin:*zz-zecblock-release.conf.candidate-*)
                printf partial > "$destination"; exit 94 ;;
            esac
            exec "$REAL_INSTALL" "$@"
        ''')
        self.command("mv", '''
            for destination do :; done
            case "${MOCK_RENAME_FAIL:-}:$destination" in
              binary:*/cipherscan-indexer|unit:*cipherscan-rust.service|dropin:*zz-zecblock-release.conf) exit 95 ;;
            esac
            exec "$REAL_MV" "$@"
        ''')
        self.command("cp", '''
            for destination do :; done
            case "${MOCK_COPY_FAIL:-}:$destination" in
              backup:*dropin.previous|rollback:*.rollback-*)
                printf partial > "$destination"; exit 96 ;;
            esac
            exec "$REAL_CP" "$@"
        ''')
        self.command("health", 'echo "{\\"healthy\\":true,\\"binary\\":\\"$1\\"}"\n')
        self.command("sleep", ":\n")

    def invoke(self, action, *extra, role=None, release_id=RELEASE_ID, sha=SHA, **changes):
        args = [action, release_id, sha, role or self.role, *extra]
        if action == "prepare" and not extra:
            args.append(self.artifact_sha)
        return subprocess.run(["bash", str(self.script), *args], env=dict(self.env, **changes),
                              text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def reset_attempt(self):
        """Forget one attempt's state so a subtest can retry the same release id."""
        if self.state.exists():
            shutil.rmtree(self.state)
        (self.root / ".deploy-releases" / "current").unlink(missing_ok=True)
        self.staged.write_bytes(self.artifact)
        self.calls.write_text("")

    def releases(self):
        return sorted(p.name for p in (self.base / "releases").iterdir())

    def snapshot(self):
        return (self.unit.read_text(), self.dropin.read_text(), self.head.read_text().strip(),
                self.loaded.read_text().strip(), self.releases())

    def original(self):
        return ("original unit " + self.role + "\n", dropin(self.old_release), OLD_SHA,
                f"{LOCK_CMD} {self.old_release}/cipherscan-indexer live", ["cipherscan-rust-main-ccccccc"])

    def restarts(self):
        return self.calls.read_text().splitlines().count("start cipherscan-rust.service")

    def service_changes(self):
        return [line for line in self.calls.read_text().splitlines()
                if line.split(" ")[0] in ("stop", "start", "restart")]


class HelperTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.primary = Host(self.temp.name, "primary")
        self.standby = Host(self.temp.name, "standby")

    def success(self, host, action, *extra, **changes):
        result = host.invoke(action, *extra, **changes)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def failed(self, host, action, *extra, **changes):
        result = host.invoke(action, *extra, **changes)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def assert_original(self, host):
        self.assertEqual(host.snapshot(), host.original())

    # --- input validation and role binding ---------------------------------

    def test_malformed_arguments_rejected_before_any_action(self):
        host = self.primary
        cases = [
            dict(release_id="123"), dict(release_id="1-1;id"), dict(release_id="../1-1"),
            dict(sha="A" * 40), dict(sha=SHA[:39]), dict(sha=SHA + " x"),
        ]
        for case in cases:
            with self.subTest(case=case):
                self.failed(host, "prepare", **case)
        for extra in [("0" * 63,), ("G" * 64,), (host.artifact_sha.upper(),)]:
            with self.subTest(extra=extra):
                self.failed(host, "prepare", *extra)
        self.failed(host, "check", host.artifact_sha)
        self.failed(host, "unknown")
        self.assert_original(host)
        self.assertFalse(host.state.exists())
        self.assertEqual(host.calls.read_text(), "")

    def test_role_argument_must_match_configured_role(self):
        self.failed(self.standby, "check", role="primary")
        self.failed(self.standby, "activate", role="primary")
        self.failed(self.primary, "prepare", role="standby")
        self.assertEqual(self.standby.restarts(), 0)
        self.assert_original(self.primary)

    def test_unconfigured_or_bad_config_refuses(self):
        for text in ["", "ROLE=writer\nREPO_URL=https://github.com/o/r.git\n",
                     "ROLE=primary\nREPO_URL=file:///root/evil\n",
                     "ROLE=primary\nREPO_URL=https://example.com/o/r.git\n"]:
            with self.subTest(text=text):
                self.primary.config.write_text(text)
                self.failed(self.primary, "check")
        self.primary.config.unlink()
        self.failed(self.primary, "check")

    # --- read-only checks ---------------------------------------------------

    def test_expected_roles_are_read_only_and_passive(self):
        for host in [self.primary, self.standby]:
            self.success(host, "check")
            self.assert_original(host)
            self.assertFalse(host.state.exists())
            self.assertEqual(host.service_changes(), [])
            self.assertNotIn("daemon-reload", host.calls.read_text())

    def test_role_change_active_or_enabled_standby_rejected_before_mutation(self):
        for host, changes in [(self.primary, {"MOCK_RECOVERY": "t"}),
                              (self.primary, {"MOCK_ACTIVE": "failed"}),
                              (self.standby, {"MOCK_RECOVERY": "f"}),
                              (self.standby, {"MOCK_ACTIVE": "active"}),
                              (self.standby, {"MOCK_ENABLED": "enabled"})]:
            with self.subTest(role=host.role, changes=changes):
                self.failed(host, "check", **changes)
                if "MOCK_ACTIVE" not in changes or host.role == "standby":
                    self.failed(host, "prepare", **changes)
                self.assert_original(host)
                self.assertFalse(host.state.exists())

    def test_unit_must_run_the_managed_release(self):
        host = self.primary
        # An unreloaded or overriding edit: systemd runs something else.
        host.loaded.write_text(f"{LOCK_CMD} /tmp/evil/cipherscan-indexer live")
        self.failed(host, "check")
        self.failed(host, "prepare")
        self.assertFalse(host.state.exists())

    def test_hand_edited_or_missing_dropin_refused(self):
        host = self.primary
        host.dropin.write_text(dropin(host.old_release) + "ExecStartPre=/bin/true\n")
        self.failed(host, "check")
        host.dropin.write_text(dropin("/opt/elsewhere"))
        self.failed(host, "check")
        host.dropin.unlink()
        self.failed(host, "check")
        self.assertFalse(host.state.exists())

    def test_status_is_read_only(self):
        for host in [self.primary, self.standby]:
            result = self.success(host, "status")
            self.assertIn(f"role={host.role}", result.stdout)
            self.assertIn("cipherscan-rust-main-ccccccc", result.stdout)
            self.assert_original(host)
            self.assertFalse(host.lock.exists())

    # --- happy path -----------------------------------------------------------

    def test_primary_prepare_migrate_activate(self):
        host = self.primary
        self.success(host, "check")
        self.success(host, "prepare")
        # Prepared, not yet live: the running unit is untouched.
        self.assertEqual(host.dropin.read_text(), dropin(host.old_release))
        self.assertEqual(host.unit.read_text(), "original unit primary\n")
        self.assertEqual(host.head.read_text().strip(), SHA)
        self.assertEqual((host.new_release / "cipherscan-indexer").read_bytes(), host.artifact)
        self.assertFalse(host.staged.exists())
        self.assertIn("fetch --quiet --no-tags https://github.com/owner/repo.git refs/heads/main",
                      host.git_log.read_text())
        self.assertIn(f"head -c 268435457 -- {host.staged}", host.runuser_log.read_text())
        self.assertEqual(host.restarts(), 0)

        self.success(host, "migrate")
        self.assertEqual(host.migrations_log.read_text().strip(),
                         f"dbname=cipherscan true {host.root.resolve()}")

        self.success(host, "activate")
        self.assertEqual(host.dropin.read_text(), dropin(host.new_release))
        self.assertEqual(host.loaded.read_text().strip(),
                         f"{LOCK_CMD} {host.new_release}/cipherscan-indexer live")
        self.assertEqual(host.unit.read_text(), "candidate unit\n")
        self.assertEqual(host.restarts(), 1)
        self.assertIn(str(host.new_release), host.state.joinpath("health.json").read_text())
        self.assertEqual(sorted(p.name for p in host.state.iterdir() if "candidate" in p.name), [])

    def test_standby_prepare_points_disabled_unit_at_release_without_starting(self):
        host = self.standby
        self.success(host, "prepare")
        self.assertEqual(host.dropin.read_text(), dropin(host.new_release))
        self.assertEqual(host.loaded.read_text().strip(),
                         f"{LOCK_CMD} {host.new_release}/cipherscan-indexer live")
        self.assertEqual(host.unit.read_text(), "candidate unit\n")
        self.assertEqual(host.service_changes(), [])
        self.success(host, "check")
        self.failed(host, "activate")
        self.failed(host, "migrate")
        self.assertEqual(host.service_changes(), [])
        self.assertFalse(host.migrations_log.exists())

    def test_identical_existing_release_is_reused_and_kept_on_rollback(self):
        host = self.primary
        host.new_release.mkdir()
        (host.new_release / "cipherscan-indexer").write_bytes(host.artifact)
        self.success(host, "prepare")
        self.assertFalse(host.state.joinpath("release.created").exists())
        self.success(host, "rollback")
        self.assertEqual((host.new_release / "cipherscan-indexer").read_bytes(), host.artifact)

    def test_different_existing_release_is_never_overwritten(self):
        host = self.primary
        host.new_release.mkdir()
        (host.new_release / "cipherscan-indexer").write_bytes(elf("other build"))
        self.failed(host, "prepare")
        self.success(host, "rollback")
        self.assertEqual((host.new_release / "cipherscan-indexer").read_bytes(), elf("other build"))
        self.assertEqual(host.head.read_text().strip(), OLD_SHA)
        self.assertEqual(host.dropin.read_text(), dropin(host.old_release))

    # --- artifact checks ------------------------------------------------------

    def test_artifact_checks_reject_before_any_mutation(self):
        host = self.primary
        bad = {
            "checksum": (host.artifact, "0" * 64),
            "not elf": (b"#!/bin/sh\nexec /bin/sh\n" + b"x" * 80, None),
            "arm64": (elf("arm", machine=b"\xb7\x00"), None),
            "32-bit": (b"\x7fELF\x01" + elf("x")[5:], None),
            "relocatable": (elf("obj", elf_type=b"\x01\x00"), None),
            "tiny": (b"\x7fELF", None),
        }
        for name, (content, digest) in bad.items():
            with self.subTest(name=name):
                host.staged.write_bytes(content)
                self.failed(host, "prepare", digest or hashlib.sha256(content).hexdigest())
                self.assertFalse(host.state.joinpath("source.changed").exists())
                self.success(host, "rollback")
                self.assert_original(host)
                host.reset_attempt()
        host.staged.unlink(missing_ok=True)
        self.failed(host, "prepare")
        self.assert_original(host)

    def test_target_must_be_current_main_on_github(self):
        self.failed(self.standby, "prepare", MOCK_REMOTE_SHA=OTHER_SHA)
        self.failed(self.standby, "prepare", MOCK_FETCH_FAIL="1")
        self.failed(self.standby, "prepare", MOCK_DIRTY="1")
        self.success(self.standby, "rollback")
        self.assert_original(self.standby)
        self.assertFalse(self.standby.state.exists())

    # --- migrations -----------------------------------------------------------

    def test_migrations_require_prepared_clean_target_checkout(self):
        host = self.primary
        self.failed(host, "migrate")
        self.success(host, "prepare")
        self.failed(host, "migrate", MOCK_UNTRACKED="1")
        self.failed(host, "migrate", MOCK_DIRTY="1")
        self.failed(host, "migrate", MOCK_RECOVERY="t")
        for url in ["postgres://u:p@h/x;DROP", "dbname=cipherscan", "postgres://u:p@h/"]:
            host.env_file.write_text(f"DATABASE_URL={url}\n")
            self.failed(host, "migrate")
        host.env_file.write_text("DATABASE_URL=postgres://u:p@h/cipherscan\n")
        host.head.write_text(OTHER_SHA + "\n")
        self.failed(host, "migrate")
        self.assertFalse(host.migrations_log.exists())

    # --- concurrency ----------------------------------------------------------

    def wait_for(self, path):
        deadline = time.monotonic() + 5
        while not path.exists():
            self.assertLess(time.monotonic(), deadline, "fixture did not reach barrier")
            time.sleep(0.01)

    def concurrent_rollback(self, action, pause_variable):
        host = self.primary
        control = host.base / "paused"
        waiting = host.base / "rollback.waiting"
        processes = []
        try:
            args = [action, RELEASE_ID, SHA, "primary"] + ([host.artifact_sha] if action == "prepare" else [])
            operation = subprocess.Popen(["bash", str(host.script), *args],
                                         env=dict(host.env, **{pause_variable: str(control)}),
                                         text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            processes.append(operation)
            self.wait_for(control.with_suffix(".entered"))
            rollback = subprocess.Popen(["bash", str(host.script), "rollback", RELEASE_ID, SHA, "primary"],
                                        env=dict(host.env, MOCK_LOCK_WAITING=str(waiting)),
                                        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            processes.append(rollback)
            self.wait_for(waiting)
            self.assertIsNone(rollback.poll())
            self.assertFalse(host.state.joinpath("rollback.done").exists())
        finally:
            control.with_suffix(".resume").touch()
            for process in processes:
                try:
                    process.communicate(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate(timeout=15)
        self.assertEqual([p.returncode for p in processes], [0, 0])
        self.assert_original(host)
        self.success(host, "rollback")
        self.assert_original(host)

    def test_rollback_waits_for_inflight_prepare_after_ssh_interruption(self):
        self.concurrent_rollback("prepare", "MOCK_PAUSE_RESET")

    def test_rollback_waits_for_inflight_activation_after_ssh_interruption(self):
        self.success(self.primary, "prepare")
        self.concurrent_rollback("activate", "MOCK_PAUSE_RESTART")

    def test_busy_transaction_lock_fails_without_mutation(self):
        with self.primary.lock.open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.failed(self.primary, "prepare", MOCK_LOCK_TIMEOUT="0.05")
        self.assert_original(self.primary)
        self.assertFalse(self.primary.state.exists())

    # --- writer lock around the restart ---------------------------------------

    def test_activation_stops_waits_for_writer_lock_then_starts(self):
        host = self.primary
        self.success(host, "prepare")
        self.success(host, "migrate")
        with host.writer_lock.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            released = threading.Timer(0.3, lambda: fcntl.flock(lock, fcntl.LOCK_UN))
            released.start()
            self.success(host, "activate")
            released.join()
        self.assertEqual([line.split(" ")[0] for line in host.calls.read_text().splitlines()
                          if line.split(" ")[0] in ("stop", "writer-lock", "start", "restart")],
                         ["stop", "writer-lock", "start"])
        self.assertTrue(host.state.joinpath("activated").exists())

    def test_activation_refuses_to_start_while_writer_lock_stays_held(self):
        host = self.primary
        self.success(host, "prepare")
        with host.writer_lock.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            result = self.failed(host, "activate", MOCK_WRITER_LOCK_WAIT="0.2")
        self.assertIn("writer lock still held", result.stderr)
        self.assertEqual(host.service_changes(), ["stop cipherscan-rust.service"])
        self.assertTrue(host.state.joinpath("restart.attempted").exists())
        self.success(host, "rollback")
        self.assert_original(host)
        self.assertEqual(host.restarts(), 1)

    def test_rollback_restart_also_waits_for_writer_lock(self):
        host = self.primary
        self.success(host, "prepare")
        self.failed(host, "activate", MOCK_HEALTH="/usr/bin/false")
        before = len(host.calls.read_text().splitlines())
        self.success(host, "rollback")
        after = [line.split(" ")[0] for line in host.calls.read_text().splitlines()[before:]
                 if line.split(" ")[0] in ("stop", "writer-lock", "start", "restart")]
        self.assertEqual(after, ["stop", "writer-lock", "start"])
        self.assert_original(host)

    def test_helper_never_uses_systemctl_restart(self):
        code = [line for line in HELPER.read_text().splitlines() if not line.lstrip().startswith("#")]
        self.assertFalse([line for line in code if "systemctl restart" in line])

    # --- failure and rollback -------------------------------------------------

    def test_rollback_without_state_only_removes_own_staged_file(self):
        for host in [self.primary, self.standby]:
            unrelated = host.staging / "cipherscan-indexer-999-1"
            unrelated.write_text("other run")
            self.success(host, "rollback")
            self.assert_original(host)
            self.assertTrue(unrelated.exists())
            self.assertFalse(host.staged.exists())
            self.assertEqual(host.calls.read_text(), "")

    def test_first_host_changed_second_untouched_rollback_is_per_host(self):
        self.success(self.primary, "prepare")
        self.failed(self.standby, "prepare", MOCK_REMOTE_SHA=OTHER_SHA)
        self.success(self.primary, "rollback")
        self.success(self.standby, "rollback")
        for host in [self.primary, self.standby]:
            self.assert_original(host)
            self.assertEqual(host.restarts(), 0)

    def test_incomplete_backup_cannot_authorize_restore_or_mutation(self):
        self.failed(self.primary, "prepare", MOCK_COPY_FAIL="backup")
        self.assertFalse(self.primary.state.joinpath("source.changed").exists())
        self.success(self.primary, "rollback")
        self.assert_original(self.primary)

    def test_partial_source_reset_is_marked_and_restored(self):
        self.failed(self.primary, "prepare", MOCK_RESET_FAIL_ONCE="1")
        self.assertTrue(self.primary.state.joinpath("source.changed").exists())
        self.success(self.primary, "rollback")
        self.assert_original(self.primary)

    def test_binary_install_or_rename_failure_removes_only_this_release(self):
        for fail in [{"MOCK_INSTALL_FAIL": "binary"}, {"MOCK_RENAME_FAIL": "binary"}]:
            with self.subTest(fail=fail):
                host = self.primary
                self.failed(host, "prepare", **fail)
                self.assertTrue(host.state.joinpath("release.created").exists())
                self.success(host, "rollback")
                self.assert_original(host)
                self.assertEqual(host.restarts(), 0)
                host.reset_attempt()

    def test_standby_unit_or_dropin_failure_restores_and_stays_passive(self):
        for fail in [{"MOCK_INSTALL_FAIL": "unit"}, {"MOCK_RENAME_FAIL": "unit"},
                     {"MOCK_INSTALL_FAIL": "dropin"}, {"MOCK_RENAME_FAIL": "dropin"}]:
            with self.subTest(fail=fail):
                host = self.standby
                self.failed(host, "prepare", **fail)
                self.success(host, "rollback")
                self.assert_original(host)
                self.assertEqual(host.restarts(), 0)
                host.reset_attempt()

    def test_failed_primary_restart_recovers_original_release_and_service(self):
        host = self.primary
        self.success(host, "prepare")
        self.success(host, "migrate")
        self.failed(host, "activate", MOCK_RESTART_FAIL="1")
        self.assertTrue(host.state.joinpath("restart.attempted").exists())
        self.success(host, "rollback")
        self.assert_original(host)
        self.assertEqual(host.restarts(), 2)

    def test_failed_activation_after_successful_restart_rolls_back(self):
        host = self.primary
        self.success(host, "prepare")
        self.failed(host, "activate", MOCK_HEALTH="/usr/bin/false")
        self.success(host, "rollback")
        self.assert_original(host)
        self.assertEqual(host.restarts(), 2)

    def test_primary_activation_unit_failure_does_not_restart_untouched_service(self):
        for fail in [{"MOCK_INSTALL_FAIL": "unit"}, {"MOCK_INSTALL_FAIL": "dropin"},
                     {"MOCK_RENAME_FAIL": "dropin"}]:
            with self.subTest(fail=fail):
                host = self.primary
                self.success(host, "prepare")
                self.failed(host, "activate", **fail)
                self.success(host, "rollback")
                self.assert_original(host)
                self.assertEqual(host.restarts(), 0)
                host.reset_attempt()

    def test_rollback_failure_is_visible_and_retry_remains_possible(self):
        self.success(self.primary, "prepare")
        self.success(self.primary, "activate")
        self.failed(self.primary, "rollback", MOCK_COPY_FAIL="rollback")
        self.assertFalse(self.primary.state.joinpath("rollback.done").exists())
        self.success(self.primary, "rollback")
        self.assert_original(self.primary)

    def test_rollback_refuses_changed_database_role_without_starting_writer(self):
        self.success(self.primary, "prepare")
        self.failed(self.primary, "activate", MOCK_RESTART_FAIL="1")
        self.failed(self.primary, "rollback", MOCK_RECOVERY="t")
        self.assertFalse(self.primary.state.joinpath("rollback.done").exists())
        self.assertEqual(self.primary.restarts(), 1)

    def stage(self, host, release_id):
        host.staging.joinpath("cipherscan-indexer-" + release_id).write_bytes(host.artifact)

    def two_releases(self, host):
        """100-1 deploys SHA, then 200-1 deploys OTHER_SHA; both activated."""
        self.stage(host, "100-1")
        self.success(host, "prepare", release_id="100-1", sha=SHA)
        self.success(host, "activate", release_id="100-1", sha=SHA)
        self.stage(host, "200-1")
        self.success(host, "prepare", release_id="200-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
        self.success(host, "activate", release_id="200-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
        live = Path(host.prefix + OTHER_SHA[:7])
        return (host.dropin.read_text(), host.loaded.read_text(), host.head.read_text(), live)

    def test_legacy_state_directories_cannot_be_rolled_back(self):
        host = self.primary
        legacy = host.root / ".deploy-releases" / "48006324985-2"
        legacy.mkdir(parents=True)
        for marker in ["source.changed", "unit.changed", "binary.changed", "restart.attempted"]:
            legacy.joinpath(marker).touch()
        legacy.joinpath("source.previous").write_text(OTHER_SHA + "\n")
        legacy.joinpath("unit.previous").write_text("ancient unit\n")
        self.failed(host, "rollback", release_id="48006324985-2")
        self.failed(host, "activate", release_id="48006324985-2")
        self.assert_original(host)
        self.assertEqual(host.restarts(), 0)

    def test_replayed_release_id_cannot_take_over_and_roll_back(self):
        # Review PoC A: re-preparing an old id used to repoint `current` at it,
        # after which rollback restored that release's backups and restarted.
        host = self.primary
        live = self.two_releases(host)
        restarts = host.restarts()
        self.stage(host, "100-1")
        self.failed(host, "prepare", release_id="100-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
        self.assertEqual((host.root / ".deploy-releases/current").read_text().strip(), "200-1")
        for sha in [SHA, OTHER_SHA, "d" * 40]:
            self.failed(host, "rollback", release_id="100-1", sha=sha)
        self.assertEqual((host.dropin.read_text(), host.loaded.read_text(), host.head.read_text()), live[:3])
        self.assertEqual(host.restarts(), restarts)
        self.assertTrue(live[3].joinpath("cipherscan-indexer").exists())

    def test_replayed_release_id_cannot_activate_an_older_build(self):
        # Review PoC A2: activate <old id> <current HEAD> repointed the unit at
        # the old release's binary.
        for host in [self.primary]:
            live = self.two_releases(host)
            restarts = host.restarts()
            self.stage(host, "100-1")
            self.failed(host, "prepare", release_id="100-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
            self.failed(host, "activate", release_id="100-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
            self.failed(host, "activate", release_id="100-1", sha=SHA)
            self.failed(host, "migrate", release_id="100-1", sha=SHA)
            self.assertEqual((host.dropin.read_text(), host.loaded.read_text(), host.head.read_text()), live[:3])
            self.assertEqual(host.restarts(), restarts)

    def test_standby_replay_cannot_repoint_the_passive_unit(self):
        host = self.standby
        self.stage(host, "100-1")
        self.success(host, "prepare", release_id="100-1", sha=SHA)
        self.stage(host, "200-1")
        self.success(host, "prepare", release_id="200-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
        live = host.dropin.read_text()
        self.failed(host, "prepare", release_id="100-1", sha=OTHER_SHA, MOCK_REMOTE_SHA=OTHER_SHA)
        self.failed(host, "rollback", release_id="100-1", sha=SHA)
        self.assertEqual(host.dropin.read_text(), live)
        self.assertEqual(host.service_changes(), [])

    def test_superseded_transaction_is_closed(self):
        host = self.primary
        self.two_releases(host)
        state = host.root / ".deploy-releases"
        self.assertTrue(state.joinpath("100-1", "closed").exists())
        self.assertFalse(state.joinpath("200-1", "closed").exists())
        # The latest one can still be rolled back (a failed Verify step).
        self.success(host, "rollback", release_id="200-1", sha=OTHER_SHA)
        self.assertEqual(host.dropin.read_text(), dropin(Path(host.prefix + SHA[:7])))
        self.assertTrue(state.joinpath("200-1", "closed").exists())
        self.failed(host, "activate", release_id="200-1", sha=OTHER_SHA)

    def test_rollback_needs_the_recorded_target_and_keeps_foreign_releases(self):
        # Review PoC B: rollback with another target sha deleted that release.
        host = self.primary
        other = Path(host.prefix + "ddddddd")
        other.mkdir()
        other.joinpath("cipherscan-indexer").write_bytes(b"x")
        self.success(host, "prepare")
        self.failed(host, "rollback", sha="d" * 40)
        self.assertTrue(other.joinpath("cipherscan-indexer").exists())
        self.assertTrue(host.new_release.joinpath("cipherscan-indexer").exists())
        self.success(host, "rollback")
        self.assertTrue(other.joinpath("cipherscan-indexer").exists())
        self.assert_original_except(host, ["cipherscan-rust-main-ccccccc", "cipherscan-rust-main-ddddddd"])

    def assert_original_except(self, host, releases):
        original = list(host.original())
        original[-1] = releases
        self.assertEqual(host.snapshot(), tuple(original))

    def test_unfinished_previous_transaction_blocks_new_prepare(self):
        host = self.primary
        self.success(host, "prepare")
        self.stage(host, "124-1")
        result = self.failed(host, "prepare", release_id="124-1")
        self.assertIn("roll it back first: sudo -n /usr/local/sbin/zecblock-indexer-deploy-priv "
                      f"rollback {RELEASE_ID} {SHA} primary", result.stderr)
        self.success(host, "rollback")
        self.success(host, "prepare", release_id="124-1")

    def test_staged_artifact_read_is_bounded_in_size_and_time(self):
        host = self.primary
        host.staged.write_bytes(host.artifact + b"x" * 64)
        self.failed(host, "prepare", MOCK_MAX_BYTES=str(len(host.artifact) + 10))
        self.assertFalse(host.state.joinpath("candidate").exists())
        self.success(host, "rollback")
        self.assert_original(host)
        host.reset_attempt()
        host.staged.unlink()
        os.mkfifo(host.staged)
        started = time.monotonic()
        self.failed(host, "prepare", MOCK_TIMEOUT="1")
        self.assertLess(time.monotonic() - started, 20)
        self.assertFalse(host.state.joinpath("candidate").exists())
        self.assert_original(host)

    def test_low_free_space_refuses_before_mutation(self):
        self.failed(self.primary, "prepare", MOCK_MIN_FREE_KB=str(2 ** 62))
        self.assertFalse(self.primary.state.exists())
        self.assert_original(self.primary)

    def test_checkout_ownership_and_modes_are_enforced(self):
        host = self.primary
        for path, mode in [(host.root, 0o775), (host.root / ".git", 0o757),
                           (host.root / "deploy", 0o775), (host.root / "schema", 0o777),
                           (host.env_file, 0o644)]:
            with self.subTest(path=path.name, mode=oct(mode)):
                before = path.stat().st_mode & 0o777
                path.chmod(mode)
                self.failed(host, "check")
                self.failed(host, "prepare")
                path.chmod(before)
                self.assertFalse(host.state.exists())
        (host.root / "schema").rmdir()
        (host.root / "schema").symlink_to(host.base)
        self.failed(host, "check")

    def test_environment_is_pinned_for_git_and_dotenv_is_never_executed(self):
        host = self.primary
        self.success(host, "prepare", GIT_DIR="/evil", GIT_CONFIG_GLOBAL="/evil", PGHOST="evil")
        log = host.git_log.read_text()
        self.assertIn("env GIT_CONFIG_NOSYSTEM=1", log)
        self.assertIn("env GIT_CONFIG_GLOBAL=/dev/null", log)
        self.assertIn("env GIT_TERMINAL_PROMPT=0", log)
        self.assertNotIn("/evil", log)
        self.assertNotIn("PGHOST", log)
        text = HELPER.read_text()
        self.assertTrue(text.startswith("#!/bin/bash -p\n"))
        self.assertIn("exec /usr/bin/env -i ZID_CLEAN=1", text)
        self.assertIn('/bin/bash -p "$SELF" "$@"', text)
        self.assertIn("SELF=/usr/local/sbin/zecblock-indexer-deploy-priv\n", text)
        self.assertNotIn('"$0"', text)
        code = [line for line in text.splitlines() if not line.lstrip().startswith("#")]
        self.assertEqual([l for l in code if " git " in f" {l} " and "git \"$@\"" not in l], [])
        sourcing = re.compile(r'(^|[;&|{(]\s*|\s)(source|\.)\s+\S*\.env')
        self.assertEqual([l for l in code if sourcing.search(l)], [])
        self.assertEqual([l for l in code if re.search(r'(^|\s)(source|eval)\s', l)], [])

    def test_health_runs_with_systemd_environment_file_and_keeps_stderr_on_host(self):
        host = self.primary
        self.success(host, "prepare")
        result = self.success(host, "activate")
        log = (host.base / "systemd-run.log").read_text()
        self.assertIn(f"EnvironmentFile={host.env_file}", log)
        self.assertIn("-p RuntimeMaxSec=60", log)
        self.assertTrue(host.state.joinpath("health.stderr").exists())
        self.assertNotIn("healthy", result.stderr)

    def test_every_invocation_is_audited(self):
        host = self.primary
        self.success(host, "check")
        self.failed(host, "prepare", "0" * 64)
        log = host.audit.read_text()
        self.assertIn(f"action=check release={RELEASE_ID} target={SHA} role=primary artifact=-", log)
        self.assertIn("action=prepare", log)
        self.assertIn("refused: artifact SHA-256 differs", log)

    def test_empty_release_directory_is_treated_as_absent(self):
        host = self.primary
        host.new_release.mkdir()
        self.success(host, "prepare")
        self.assertTrue(host.state.joinpath("release.created").exists())
        self.success(host, "rollback")
        self.assert_original(host)

    def test_successful_standby_prepare_and_idempotent_rollback_never_start_writer(self):
        self.success(self.standby, "prepare")
        self.success(self.standby, "rollback")
        self.success(self.standby, "rollback")
        self.assert_original(self.standby)
        self.assertEqual(self.standby.service_changes(), [])


class InstallScriptTests(unittest.TestCase):
    def render(self, path, definitions):
        script = (f"WRITER_LOCK_CMD='{LOCK_CMD}'\n"
                  + "\n".join(definitions) + "\nrender_dropin /root/cipherscan-rust-main-1234567\n")
        return subprocess.run(["bash", "-c", script], check=True, text=True,
                              stdout=subprocess.PIPE).stdout

    def function(self, text, name):
        start = text.index(name + "() {")
        return text[start:text.index("\n}\n", start) + 3]

    def test_install_writes_the_dropin_format_the_helper_accepts(self):
        helper = HELPER.read_text()
        exec_line = next(line for line in helper.splitlines() if line.startswith("exec_line()"))
        from_helper = self.render(HELPER, [exec_line, self.function(helper, "render_dropin")])
        from_install = self.render(INSTALL, [self.function(INSTALL.read_text(), "render_dropin")])
        self.assertEqual(from_helper, from_install)
        self.assertEqual(from_helper, dropin("/root/cipherscan-rust-main-1234567"))

    def test_sudo_grant_names_only_the_helper(self):
        text = INSTALL.read_text()
        self.assertIn("printf '%s ALL=(root) NOPASSWD: %s\\n' \"$DEPLOY_USER\" \"$HELPER\"", text)
        self.assertIn("HELPER=/usr/local/sbin/zecblock-indexer-deploy-priv", text)
        self.assertIn("visudo -cf", text)

    def test_scripts_pass_shellcheck_when_available(self):
        shellcheck = shutil.which("shellcheck")
        if not shellcheck:
            self.skipTest("shellcheck not installed")
        subprocess.run([shellcheck, str(HELPER), str(INSTALL)], check=True)


if __name__ == "__main__":
    unittest.main()

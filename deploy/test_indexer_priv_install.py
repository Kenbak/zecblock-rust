"""Run deploy/priv/install.sh against a synthetic host.

Root-owned paths move into a temporary directory; systemd, PostgreSQL, sudo,
visudo and the account lookups are small fakes. The systemd fake loads drop-ins
the way systemd does (sorted, `ExecStart=` resets) only on daemon-reload.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

HERE = Path(__file__).parent
INSTALL = HERE / "priv" / "install.sh"
HELPER = HERE / "priv" / "zecblock-indexer-deploy-priv"
LOCK_CMD = "/usr/bin/flock -n /run/cipherscan-indexer.lock"

# The two drop-ins on the mainnet hosts on 2026-12-21 (read-only check).
PRIMARY_DROPIN = ("release-c27b8bc.conf", "c27b8bc",
                  "[Service]\nExecStart=\n"
                  f"ExecStart={LOCK_CMD} /root/cipherscan-rust-main-c27b8bc/cipherscan-indexer live\n")
STANDBY_DROPIN = ("nu8-ef6a440.conf", "ef6a440",
                  "# 2026-12-15: final NU8 rules, zecblock-rust main ef6a440 CI build (sha256 87280aa5...)."
                  " Unit stays disabled (passive standby).\n[Service]\nExecStart=\n"
                  f"ExecStart={LOCK_CMD} /root/cipherscan-rust-main-ef6a440/cipherscan-indexer live\n")

SYSTEMCTL = r'''
import json, os, pathlib, random, sys
args = sys.argv[1:]
log = pathlib.Path(os.environ["MOCK_CALLS"])
with log.open("a") as f:
    f.write(" ".join(args) + "\n")
dropins = pathlib.Path(os.environ["MOCK_DROPIN_DIR"])
loaded_file = pathlib.Path(os.environ["MOCK_LOADED"])

def load():
    execs, other, paths = [], {}, []
    for conf in sorted(dropins.glob("*.conf")):
        paths.append(str(conf))
        for line in conf.read_text().splitlines():
            if not line or line[0] in "#;[" or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key == "ExecStart":
                execs = [] if value == "" else [value]
            else:
                other[key] = value
    return {"exec": execs[-1] if execs else "", "other": other, "paths": paths}

if not loaded_file.exists():
    loaded_file.write_text(json.dumps(load()))
state = json.loads(loaded_file.read_text())
cmd = args[0]
if cmd == "daemon-reload":
    state = load()
    reloads = int(os.environ.get("MOCK_RELOADS", "0") or 0)
    count_file = loaded_file.with_suffix(".reloads")
    count = int(count_file.read_text()) + 1 if count_file.exists() else 1
    count_file.write_text(str(count))
    if os.environ.get("MOCK_DRIFT_ON_RELOAD") == str(count):
        state["other"]["Environment"] = "DRIFT=1"
    loaded_file.write_text(json.dumps(state))
elif cmd == "show":
    exec_value = ("{ path=/usr/bin/flock ; argv[]=%s ; ignore_errors=no ; start_time=[Mon 2026-12-21] ;"
                  " stop_time=[n/a] ; pid=%d ; code=(null) ; status=0/0 }" % (state["exec"], random.randint(2, 99999)))
    if "-p" in args and "--value" in args:
        print(exec_value)
    else:
        print("Type=simple")
        print("ExecStart=" + exec_value)
        print("MemoryCurrent=%d" % random.randint(1, 10**9))
        print("ActiveEnterTimestamp=Mon 2026-12-21 %02d:00:00 UTC" % random.randint(0, 23))
        print("DropInPaths=" + " ".join(state["paths"]))
        print("User=root")
        deps = ["network-online.target", "postgresql.service", "zakurad-mainnet.service", "sysinit.target"]
        if os.environ.get("MOCK_SHUFFLE") == "1":
            random.shuffle(deps)
        print("After=" + " ".join(deps))
        for key, value in sorted(state["other"].items()):
            print(f"{key}={value}")
elif cmd == "is-enabled":
    print(os.environ["MOCK_ENABLED"])
    sys.exit(0 if os.environ["MOCK_ENABLED"] == "enabled" else 1)
elif cmd == "is-active":
    print(os.environ["MOCK_ACTIVE"])
    sys.exit(0 if os.environ["MOCK_ACTIVE"] == "active" else 3)
else:
    sys.exit(90)
'''


class InstallHost:
    def __init__(self, base, role, dropin=None, config_dir_mode=0o700):
        self.role = role
        self.base = Path(base) / role
        self.bin = self.base / "commands"
        self.bin.mkdir(parents=True)
        self.helper = self.base / "sbin" / "zecblock-indexer-deploy-priv"
        self.helper.parent.mkdir()
        self.config_dir = self.base / "etc-zecblock"
        if config_dir_mode is not None:
            self.config_dir.mkdir()
            self.config_dir.chmod(config_dir_mode)
            (self.config_dir / "api.env").write_text("SECRET=1\n")
        self.sudoers = self.base / "sudoers.d" / "zecblock-indexer-deploy"
        self.sudoers.parent.mkdir()
        self.home = self.base / "deploy-home"
        self.home.mkdir()
        self.checkout = self.base / "checkout"
        for sub in ["", ".git", "deploy", "schema", ".deploy-releases"]:
            (self.checkout / sub).mkdir(exist_ok=True)
            (self.checkout / sub).chmod(0o755 if sub != ".deploy-releases" else 0o700)
        (self.checkout / ".env").write_text("DATABASE_URL=postgres://u:p@h/db\n")
        (self.checkout / ".env").chmod(0o600)
        self.dropin_dir = self.base / "cipherscan-rust.service.d"
        self.dropin_dir.mkdir()
        self.prefix = str(self.base / "cipherscan-rust-main-")
        name, sha7, text = dropin or (PRIMARY_DROPIN if role == "primary" else STANDBY_DROPIN)
        self.release = Path(self.prefix + sha7)
        self.release.mkdir()
        (self.release / "cipherscan-indexer").write_text("#!/bin/sh\n")
        (self.release / "cipherscan-indexer").chmod(0o755)
        self.legacy = self.dropin_dir / name
        self.legacy_text = text.replace("/root/cipherscan-rust-main-", self.prefix)
        self.legacy.write_text(self.legacy_text)
        self.exec_line = f"{LOCK_CMD} {self.release}/cipherscan-indexer live"
        self.managed = self.dropin_dir / "zz-zecblock-release.conf"
        self.calls = self.base / "systemctl.log"
        self.calls.touch()
        self.sudo_log = self.base / "sudo.log"
        self.sudo_log.touch()
        self.loaded = self.base / "loaded.json"
        self.scripts = self.base / "priv"
        self.scripts.mkdir()
        shutil.copy(HELPER, self.scripts / "zecblock-indexer-deploy-priv")
        self.script = self.scripts / "install.sh"
        self.script.write_text(self.patched())
        self.env = dict(os.environ, MOCK_CALLS=str(self.calls), MOCK_DROPIN_DIR=str(self.dropin_dir),
                        MOCK_LOADED=str(self.loaded), MOCK_SUDO=str(self.sudo_log), MOCK_HOME=str(self.home),
                        MOCK_RECOVERY="f" if role == "primary" else "t",
                        MOCK_ENABLED="enabled" if role == "primary" else "disabled",
                        MOCK_ACTIVE="active" if role == "primary" else "inactive")
        self.commands()

    def patched(self):
        text = INSTALL.read_text()
        replacements = {
            "export PATH=/usr/sbin:/usr/bin:/sbin:/bin\n": f"export PATH={self.bin}:/usr/sbin:/usr/bin:/sbin:/bin\n",
            "REQUIRE_EUID=0\n": f"REQUIRE_EUID={os.geteuid()}\n",
            "OWNER_UID=0\n": f"OWNER_UID={os.getuid()}\n",
            "HELPER=/usr/local/sbin/zecblock-indexer-deploy-priv\n": f"HELPER={self.helper}\n",
            "CONFIG_DIR=/etc/zecblock\n": f"CONFIG_DIR={self.config_dir}\n",
            "SUDOERS=/etc/sudoers.d/zecblock-indexer-deploy\n": f"SUDOERS={self.sudoers}\n",
            "HOME_DIR=/var/lib/zecblock-deploy\n": f"HOME_DIR={self.home}\n",
            "CHECKOUT=/root/cipherscan-rust\n": f"CHECKOUT={self.checkout}\n",
            "DROPIN_DIR=/etc/systemd/system/cipherscan-rust.service.d\n": f"DROPIN_DIR={self.dropin_dir}\n",
            "RELEASE_PREFIX=/root/cipherscan-rust-main-\n": f"RELEASE_PREFIX={self.prefix}\n",
            "ROOT_OWNER=(-o root -g root)\n": "ROOT_OWNER=()\n",
            "DEPLOY_OWNER=(-o zecblock-deploy -g zecblock-deploy)\n": "DEPLOY_OWNER=()\n",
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

    def commands(self):
        self.command("systemctl", SYSTEMCTL, interpreter=sys.executable)
        self.command("id", 'exit 0\n')
        self.command("getent", 'echo "zecblock-deploy:x:995:986::$MOCK_HOME:/bin/bash"\n')
        self.command("visudo", '[ "${MOCK_VISUDO_FAIL:-0}" != 1 ]\n')
        self.command("runuser", '''
            [ "$1 $2 $3" = "-u zecblock-deploy --" ] || exit 97
            shift 3
            exec "$@"
        ''')
        self.command("sudo", '''
            if [ "$1 $2" = "-u postgres" ]; then printf '%s\\n' "$MOCK_RECOVERY"; exit 0; fi
            printf '%s\\n' "$*" >> "$MOCK_SUDO"
            [ "${MOCK_CHECK_FAIL:-0}" != 1 ]
        ''')

    def run(self, *args, **changes):
        return subprocess.run(["bash", str(self.script), *args], env=dict(self.env, **changes),
                              text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def tree(self):
        """Every path under the host, with content for files (what a run may change)."""
        out = {}
        for path in sorted(self.base.rglob("*")):
            if path.parent == self.bin or path.name in {"systemctl.log", "loaded.json", "loaded.reloads"}:
                continue
            rel = str(path.relative_to(self.base))
            out[rel] = (oct(path.stat().st_mode & 0o7777),
                        path.read_text() if path.is_file() else None)
        return out

    def effective(self):
        res = subprocess.run([str(self.bin / "systemctl"), "show", "-p", "ExecStart", "--value", "x"],
                             env=self.env, text=True, stdout=subprocess.PIPE, check=True)
        return res.stdout.split("argv[]=", 1)[1].split(" ; ignore_errors=", 1)[0]


def managed_text(release):
    return ("# Managed by zecblock-indexer-deploy-priv. Release changes go through it.\n"
            f"[Service]\nExecStart=\nExecStart={LOCK_CMD} {release}/cipherscan-indexer live\n")


class InstallTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def host(self, role="primary", **kw):
        return InstallHost(self.temp.name, role, **kw)

    def assert_untouched(self, host, before):
        self.assertEqual(host.tree(), before)
        self.assertNotIn("daemon-reload", host.calls.read_text())
        self.assertNotIn("restart", host.calls.read_text())

    def test_arguments_are_strict(self):
        host = self.host()
        before = host.tree()
        for args in [(), ("writer",), ("primary", "--dryrun"), ("primary", "--dry-run", "x"),
                     ("primary", "yes"), ("--dry-run", "primary"), ("standby", "")]:
            with self.subTest(args=args):
                result = host.run(*args)
                self.assertEqual(result.returncode, 64, result.stderr)
        self.assert_untouched(host, before)

    def test_dry_run_changes_nothing(self):
        for role in ["primary", "standby"]:
            with self.subTest(role=role):
                host = self.host(role)
                before = host.tree()
                result = host.run(role, "--dry-run")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("nothing changed", result.stdout)
                self.assert_untouched(host, before)
                self.assertEqual(host.sudo_log.read_text(), "")

    def adopt(self, role):
        host = self.host(role)
        before_exec = host.effective()
        result = host.run(role)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(host.effective(), before_exec)
        self.assertEqual(host.managed.read_text(), managed_text(host.release))
        self.assertFalse(host.legacy.exists())
        moved = list((host.checkout / ".deploy-releases").glob("pre-priv-install-*/" + host.legacy.name))
        self.assertEqual(len(moved), 1)
        self.assertEqual(moved[0].read_text(), host.legacy_text)
        self.assertNotIn("restart", host.calls.read_text())
        self.assertEqual((host.config_dir / "indexer-deploy.env").read_text(),
                         f"ROLE={role}\nREPO_URL=https://github.com/Kenbak/zecblock-rust.git\n")
        self.assertEqual(host.sudoers.read_text(),
                         f"zecblock-deploy ALL=(root) NOPASSWD: {host.helper}\n")
        self.assertEqual(oct(host.sudoers.stat().st_mode & 0o777), "0o440")
        self.assertEqual(host.helper.read_bytes(), HELPER.read_bytes())
        self.assertEqual(oct((host.home / "indexer-staging").stat().st_mode & 0o777), "0o700")
        self.assertIn(f"-n {host.helper} check 0-0 {'0' * 40} {role}", host.sudo_log.read_text())
        return host

    def test_adopts_the_real_primary_dropin(self):
        self.adopt("primary")

    def test_adopts_the_real_standby_dropin(self):
        self.adopt("standby")

    def test_existing_config_directory_mode_is_never_loosened(self):
        host = self.adopt("primary")
        self.assertEqual(oct(host.config_dir.stat().st_mode & 0o777), "0o700")
        self.assertEqual((host.config_dir / "api.env").read_text(), "SECRET=1\n")

    def test_missing_config_directory_is_created_private(self):
        host = self.host(config_dir_mode=None)
        result = host.run("primary")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(oct(host.config_dir.stat().st_mode & 0o777), "0o700")

    def test_dropin_with_other_settings_is_refused_before_any_change(self):
        for extra in ["ExecStartPre=/bin/true\n", "ExecStartPost=/bin/true\n", "Environment=X=1\n",
                      "User=nobody\n", "[Unit]\n"]:
            with self.subTest(extra=extra):
                host = InstallHost(tempfile.mkdtemp(dir=self.temp.name), "primary")
                host.legacy.write_text(host.legacy_text + extra)
                before = host.tree()
                result = host.run("primary")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("sets more than the release ExecStart", result.stderr)
                self.assert_untouched(host, before)

    def test_different_execstart_in_a_dropin_is_refused(self):
        host = self.host()
        (host.dropin_dir / "50-old.conf").write_text(
            f"[Service]\nExecStart=\nExecStart={LOCK_CMD} /elsewhere/cipherscan-indexer live\n")
        before = host.tree()
        result = host.run("primary")
        self.assertNotEqual(result.returncode, 0)
        self.assert_untouched(host, before)

    def test_unrelated_dropins_stay_in_place(self):
        host = self.host()
        limits = host.dropin_dir / "10-limits.conf"
        limits.write_text("[Service]\nLimitNOFILE=131072\nExecStartPre=/bin/true\n")
        result = host.run("primary")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(limits.exists())
        self.assertFalse(host.legacy.exists())

    def test_insecure_checkout_or_config_dir_refused_before_any_change(self):
        for target, mode in [("checkout", 0o775), ("checkout/.git", 0o777), ("checkout/schema", 0o757),
                             ("checkout/.env", 0o644), ("etc-zecblock", 0o770)]:
            with self.subTest(target=target):
                host = InstallHost(tempfile.mkdtemp(dir=self.temp.name), "primary")
                (host.base / target).chmod(mode)
                before = host.tree()
                result = host.run("primary")
                self.assertNotEqual(result.returncode, 0)
                self.assert_untouched(host, before)

    def test_bad_sudoers_or_role_mismatch_refused_before_any_change(self):
        host = self.host()
        before = host.tree()
        self.assertNotEqual(host.run("primary", MOCK_VISUDO_FAIL="1").returncode, 0)
        self.assertNotEqual(host.run("standby").returncode, 0)
        self.assertNotEqual(host.run("primary", MOCK_RECOVERY="t").returncode, 0)
        self.assert_untouched(host, before)
        standby = self.host("standby")
        before = standby.tree()
        self.assertNotEqual(standby.run("standby", MOCK_ACTIVE="active").returncode, 0)
        self.assertNotEqual(standby.run("standby", MOCK_ENABLED="enabled").returncode, 0)
        self.assert_untouched(standby, before)

    def test_configuration_drift_during_adoption_is_reverted(self):
        for reload in ["1", "2"]:
            with self.subTest(reload=reload):
                host = InstallHost(tempfile.mkdtemp(dir=self.temp.name), "primary")
                result = host.run("primary", MOCK_DRIFT_ON_RELOAD=reload)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("reverted", result.stderr)
                self.assertIn("> Environment=DRIFT=1", result.stderr)
                self.assertEqual(host.legacy.read_text(), host.legacy_text)
                self.assertFalse(host.managed.exists())
                self.assertFalse(host.sudoers.exists())
                self.assertNotIn("restart", host.calls.read_text())

    def test_reordered_dependency_lists_are_not_a_change(self):
        host = self.host()
        result = host.run("primary", MOCK_SHUFFLE="1")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(host.managed.read_text(), managed_text(host.release))

    def test_failed_final_check_explains_how_to_remove_the_grant(self):
        host = self.host()
        result = host.run("primary", MOCK_CHECK_FAIL="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(host.sudoers.exists())
        self.assertIn(f"rm -f {host.sudoers}", result.stderr)

    def test_second_run_is_idempotent(self):
        host = self.adopt("primary")
        result = host.run("primary")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("managed drop-in already present", result.stdout)
        self.assertEqual(host.managed.read_text(), managed_text(host.release))


if __name__ == "__main__":
    unittest.main()

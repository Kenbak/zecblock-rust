"""Run zecblock-collectors-deploy-priv against a synthetic host."""
import hashlib
import os
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

HERE = Path(__file__).parent
HELPER = HERE / "priv" / "zecblock-collectors-deploy-priv"
INSTALL = HERE / "priv" / "install-collectors.sh"
WORKFLOW = HERE.parent / ".github/workflows/deploy.yml"
RELEASE_ID = "123-1"


class HelperTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.staging, self.work, self.bin = (self.base / n for n in ("staging", "work", "bin"))
        for path in (self.staging, self.work, self.bin):
            path.mkdir()
        self.artifact = b"\x7fELF new build"
        self.sha = hashlib.sha256(self.artifact).hexdigest()
        self.staged = self.staging / f"cipherscan-indexer-{RELEASE_ID}"
        self.staged.write_bytes(self.artifact)
        self.calls = self.base / "tool.log"
        self.audit = self.base / "audit.log"
        self.runuser = self.base / "runuser.log"
        self.tool = self.base / "tool.py"
        self.tool.write_text(textwrap.dedent(f'''
            import hashlib, os, sys
            a = sys.argv
            data = open(a[a.index("--artifact") + 1], "rb").read()
            if hashlib.sha256(data).hexdigest() != a[a.index("--sha256") + 1]:
                sys.exit(2)
            open({str(self.calls)!r}, "a").write("dry\\n" if "--dry-run" in a else "install\\n")
            print("cipherscan-remote-collector@partner.service  old -> new")
            sys.exit(int(os.environ.get("MOCK_TOOL_STATUS", "0")))
        '''))
        self.tool.chmod(0o755)
        self.command("logger", f'shift 3; printf "%s\\n" "$*" >> {self.audit}')
        self.command("runuser", f'[ "$1 $2 $3" = "-u zecblock-deploy --" ] || exit 97\nshift 3\n'
                                f'printf "%s\\n" "$*" >> {self.runuser}\nexec "$@"')
        self.command("timeout", 'shift 3; exec "$@"')
        text = HELPER.read_text()
        for old, new in {
            "export PATH=/usr/sbin:/usr/bin:/sbin:/bin\n": f"export PATH={self.bin}:$PATH\n",
            "TOOL=/usr/local/lib/zecblock/deploy-indexer-artifact.py\n": f"TOOL={self.tool}\n",
            "STAGING_DIR=/var/lib/zecblock-deploy/indexer-staging\n": f"STAGING_DIR={self.staging}\n",
            "WORK_ROOT=/var/tmp\n": f"WORK_ROOT={self.work}\n",
            "OWNER_UID=0\n": f"OWNER_UID={os.getuid()}\n",
            "MAX_ARTIFACT_BYTES=268435456\n": "MAX_ARTIFACT_BYTES=64\n",
        }.items():
            self.assertEqual(text.count(old), 1, old)
            text = text.replace(old, new)
        self.script = self.base / "helper"
        self.script.write_text(text)

    def command(self, name, body):
        path = self.bin / name
        path.write_text("#!/bin/bash\n" + body + "\n")
        path.chmod(0o755)

    def invoke(self, *args, **env):
        return subprocess.run(["bash", str(self.script), *args], text=True, capture_output=True,
                              env=dict(os.environ, ZCD_CLEAN="1", **env))

    def tool_calls(self):
        return self.calls.read_text().split() if self.calls.exists() else []

    def test_check_is_a_dry_run_and_install_is_not(self):
        for action, expected in (("check", ["dry"]), ("install", ["dry", "install"])):
            result = self.invoke(action, RELEASE_ID, self.sha)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(self.tool_calls(), expected)
        self.assertEqual(list(self.work.iterdir()), [])
        # The binary is read as the deploy user, never as root.
        self.assertIn(f"head -c 65 -- {self.staged}", self.runuser.read_text())

    def test_output_hides_instance_names_that_the_journal_keeps(self):
        result = self.invoke("check", RELEASE_ID, self.sha)
        self.assertNotIn("partner", result.stdout + result.stderr)
        self.assertIn("cipherscan-remote-collector@*.service", result.stdout)
        self.assertIn("@partner.service", self.audit.read_text())

    def test_tool_failure_is_reported_and_leaves_no_copy(self):
        self.assertEqual(self.invoke("install", RELEASE_ID, self.sha, MOCK_TOOL_STATUS="1").returncode, 1)
        self.assertEqual(self.invoke("install", RELEASE_ID, "a" * 64).returncode, 2)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_bad_arguments_never_reach_the_tool(self):
        for args in ((), ("install",), ("install", RELEASE_ID), ("rollback", RELEASE_ID, self.sha),
                     ("install", "../x", self.sha), ("install", RELEASE_ID, "x" * 64),
                     ("install", RELEASE_ID, self.sha, "extra"), ("clean", RELEASE_ID, self.sha),
                     ("clean", "1-1;id")):
            self.assertNotEqual(self.invoke(*args).returncode, 0, args)
        self.assertEqual(self.tool_calls(), [])
        self.assertTrue(self.staged.exists())

    def test_oversized_or_missing_artifact_is_refused(self):
        self.staged.write_bytes(b"\x7fELF" + b"x" * 100)
        self.assertIn("too large", self.invoke("install", RELEASE_ID, self.sha).stderr)
        self.staged.unlink()
        self.assertIn("cannot read", self.invoke("install", RELEASE_ID, self.sha).stderr)
        self.assertEqual(self.tool_calls(), [])

    def test_writable_or_linked_tool_is_refused(self):
        self.tool.chmod(0o775)
        self.assertIn("writable", self.invoke("install", RELEASE_ID, self.sha).stderr)
        self.tool.chmod(0o755)
        real = self.tool.rename(self.base / "real.py")
        self.tool.symlink_to(real)
        self.assertIn("symlink", self.invoke("install", RELEASE_ID, self.sha).stderr)
        self.assertEqual(self.tool_calls(), [])

    def test_clean_removes_only_this_release(self):
        other = self.staging / "cipherscan-indexer-124-1"
        other.touch()
        self.assertEqual(self.invoke("clean", RELEASE_ID).returncode, 0)
        self.assertEqual(list(self.staging.iterdir()), [other])


class BoundaryTests(unittest.TestCase):
    def test_grant_names_only_the_helper_and_is_written_last(self):
        text = INSTALL.read_text()
        self.assertIn("printf '%s ALL=(root) NOPASSWD: %s\\n' \"$DEPLOY_USER\" \"$HELPER\"", text)
        self.assertGreater(text.index('"$SUDOERS"\nrunuser'), text.index('zecblock-collectors-deploy-priv" "$HELPER"'))
        self.assertIn("printf 'restrict %s\\n' \"$key\"", text)

    def test_collectors_follow_a_verified_release_and_cannot_roll_it_back(self):
        deploy, collectors = WORKFLOW.read_text().split("\n  collectors:\n")
        self.assertIn("needs: deploy", collectors)
        self.assertIn("needs.deploy.outputs.sha256", collectors)
        self.assertNotIn("zecblock-indexer-deploy-priv", collectors)
        self.assertNotIn("always()", collectors.split("steps:")[0])
        # Every host passes the dry run before the first one changes.
        self.assertLess(collectors.index("priv check"), collectors.index("priv install"))
        self.assertIn("sha256: ${{ steps.artifact.outputs.sha256 }}", deploy)

    def test_scripts_parse_and_pass_shellcheck_when_available(self):
        subprocess.run(["bash", "-n", str(HELPER)], check=True)
        subprocess.run(["bash", "-n", str(INSTALL)], check=True)
        if shutil.which("shellcheck"):
            subprocess.run(["shellcheck", str(HELPER), str(INSTALL)], check=True)


if __name__ == "__main__":
    unittest.main()

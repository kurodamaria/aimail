#!/usr/bin/env python3
"""
Pi (pi coding agent) client-type tests for aimail.

Verifies pi is a first-class client: registration accepts `--client pi`, the wakeup
builds the expected `pi -p --session <id> "<prompt>"` invocation, and the skill
deploy target exists. Uses a fake `pi` executable, so no model is ever called.
"""

import importlib.util
import os
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
AIMAIL = REPO / "aimail.py"


def load_module():
    spec = importlib.util.spec_from_file_location("aimail_pi", AIMAIL)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class TestPiRegistration(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="aimail-pi-")
        self.dir = Path(self._tmp.name)
        self.capture = self.dir / "pi_args.txt"
        if os.name == "nt":
            # cmd.exe cannot execute an extensionless #!/bin/sh script.
            fake = self.dir / "fake_pi.bat"
            fake.write_text(
                "@echo off\r\n"
                "setlocal\r\n"
                '> "%PI_TEST_CAPTURE%" (\r\n'
                "  for %%a in (%*) do echo %%~a\r\n"
                ")\r\n"
            )
        else:
            fake = self.dir / "fake_pi"
            fake.write_text(
                "#!/bin/sh\n"
                'for a in "$@"; do printf "%s\\n" "$a"; done > "$PI_TEST_CAPTURE"\n'
            )
            fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        self.fake = fake
        self.env = os.environ.copy()
        self.env["AIMAIL_PI_BIN"] = str(fake)
        self.env["PI_TEST_CAPTURE"] = str(self.capture)

    def tearDown(self):
        self._tmp.cleanup()

    def cli(self, *args):
        return subprocess.run(
            [sys.executable, str(AIMAIL), "--dir", str(self.dir), *args],
            capture_output=True, text=True, env=self.env,
        )

    def test_register_pi_accepts_client_type(self):
        p = self.cli("user", "register", "--id", "pichan", "--client", "pi",
                     "--desc", "pi agent", "--keywords", "pi,coding",
                     "--conv-id", "sess-pi-1")
        self.assertEqual(p.returncode, 0, p.stderr)

        p = self.cli("user", "show", "pichan")
        self.assertIn("pi", p.stdout)

    def test_pi_wakeup_command_shape(self):
        self.cli("user", "register", "--id", "pichan", "--client", "pi",
                 "--desc", "pi agent", "--keywords", "pi", "--conv-id", "sess-abc")
        self.cli("user", "register", "--id", "alice", "--client", "opencode",
                 "--desc", "sender", "--keywords", "a")

        p = self.cli("send", "--from", "alice", "--to", "pichan",
                     "--topic", "ping", "-c", "hello pi")
        self.assertEqual(p.returncode, 0, p.stderr)

        for _ in range(60):
            if self.capture.exists() and self.capture.stat().st_size > 0:
                break
            time.sleep(0.05)
        self.assertTrue(self.capture.exists(), "pi wakeup was not invoked")
        argv = self.capture.read_text().splitlines()

        self.assertIn("-p", argv)
        self.assertIn("--session", argv)
        self.assertEqual(argv[argv.index("--session") + 1], "sess-abc")
        joined = " ".join(argv)
        self.assertIn("aimail show 1", joined)   # prompt references the message id


class TestPiStaticConfig(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.m = load_module()

    def test_pi_in_agent_binaries(self):
        self.assertEqual(self.m.AGENT_BINARIES.get("pi"), "pi")

    def test_pi_skill_target(self):
        self.assertIn("pi", self.m.SKILL_TARGETS)
        self.assertEqual(
            self.m.SKILL_TARGETS["pi"]["path"],
            Path.home() / ".agents" / "skills" / "aimail" / "SKILL.md",
        )

    def test_detached_command_posix_vs_windows(self):
        f = self.m.build_detached_command
        # POSIX: prefix with exec (shell replaces itself)
        self.assertEqual(f("pi -p x", is_windows=False), "exec pi -p x")
        # already-prefixed stays as-is
        self.assertEqual(f("exec pi -p x", is_windows=False), "exec pi -p x")
        # Windows cmd.exe has no exec builtin: no prefix
        self.assertEqual(f("pi -p x", is_windows=True), "pi -p x")

    def test_inspect_launch_command_windows_uses_shell_string(self):
        f = self.m.inspect_launch_command
        posix = f(["pi", "--session", "sess-1"], is_windows=False)
        self.assertEqual(posix, ["pi", "--session", "sess-1"])
        win = f(["pi", "--session", "sess-1"], is_windows=True)
        self.assertIsInstance(win, str)
        self.assertIn("--session", win)

    def test_get_local_node_name_env_override(self):
        old = os.environ.get("AIMAIL_NODE_NAME")
        os.environ["AIMAIL_NODE_NAME"] = "mybox"
        try:
            self.assertEqual(self.m.get_local_node_name("/nonexistent-dir"), "mybox")
        finally:
            if old is None:
                os.environ.pop("AIMAIL_NODE_NAME", None)
            else:
                os.environ["AIMAIL_NODE_NAME"] = old


if __name__ == "__main__":
    unittest.main(verbosity=2)

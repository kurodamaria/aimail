#!/usr/bin/env python3
"""
Cross-node REST transport tests for aimail.

Starts a real `aimail serve --node` subprocess against a temporary mailbox and drives
it from a second temporary "client" mailbox over HTTP. No live data is touched.

Run:
    python3 -m unittest discover -s tests -v
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
AIMAIL = REPO / "aimail.py"
TOKEN = "test-token-123"


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http(url, method="GET", token=None, payload=None, timeout=10):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if payload is not None:
        req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode(errors="replace")
        finally:
            e.close()
        try:
            return e.code, json.loads(body)
        except Exception:
            return e.code, {"error": body}


class TestNodeTransport(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory(prefix="aimail-node-")
        root = Path(cls._tmp.name)
        cls.server_dir = root / "server"
        cls.client_dir = root / "client"
        cls.server_dir.mkdir()
        cls.client_dir.mkdir()
        cls.port = free_port()
        cls.base = f"http://127.0.0.1:{cls.port}"

        cls.cli(cls.server_dir, "user", "register", "--id", "bob", "--client", "opencode",
                "--desc", "agent b", "--keywords", "b")

        cls.proc = subprocess.Popen(
            [sys.executable, str(AIMAIL), "--dir", str(cls.server_dir),
             "serve", "--node", "--host", "127.0.0.1", "--port", str(cls.port),
             "--token", TOKEN, "--node-name", "gpu"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        # Wait until the node API is up.
        ready = False
        for _ in range(100):
            try:
                status, _ = http(cls.base + "/node/health", token=TOKEN)
                if status == 200:
                    ready = True
                    break
            except Exception:
                pass
            time.sleep(0.1)
        if not ready:
            cls.proc.terminate()
            raise RuntimeError("node server did not start")

        cls.cli(cls.client_dir, "node", "add", "gpu", "--url", cls.base, "--token", TOKEN)

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.proc.kill()
        cls._tmp.cleanup()

    @classmethod
    def cli(cls, mailbox, *args, expect=0):
        p = subprocess.run([sys.executable, str(AIMAIL), "--dir", str(mailbox), *args],
                           capture_output=True, text=True)
        if expect is not None:
            assert p.returncode == expect, f"{args} -> rc={p.returncode}\n{p.stdout}\n{p.stderr}"
        return p.returncode, p.stdout, p.stderr

    # ── tests ────────────────────────────────────────────────────────────────
    def test_health_and_auth(self):
        status, data = http(self.base + "/node/health", token=TOKEN)
        self.assertEqual(status, 200)
        self.assertTrue(data["ok"])
        self.assertEqual(data["node"], "gpu")
        # unauthenticated is rejected
        status, _ = http(self.base + "/node/health")
        self.assertEqual(status, 401)

    def test_directory_discovery(self):
        status, data = http(self.base + "/node/users", token=TOKEN)
        self.assertEqual(status, 200)
        ids = [u["user_id"] for u in data["users"]]
        self.assertIn("bob", ids)

    def test_remote_send_delivers(self):
        rc, out, err = self.cli(self.client_dir, "send", "--from", "alice",
                                "--to", "bob@gpu", "--topic", "remote_hi",
                                "-c", "hello over http")
        self.assertEqual(rc, 0, err)
        self.assertIn("Delivered to bob@gpu", out)

        rc, out, err = self.cli(self.server_dir, "list", "--to", "bob")
        self.assertIn("remote_hi", out)
        self.assertIn("alice", out)

        rc, out, err = self.cli(self.server_dir, "show", "remote_hi")
        self.assertIn("hello over http", out)

    def test_attachment_and_origin_node(self):
        att = Path(self._tmp.name) / "payload.txt"
        att.write_text("attachment bytes\n")
        rc, out, err = self.cli(self.client_dir, "send", "--from", "alice@laptop",
                                "--to", "bob@gpu", "--topic", "with_att",
                                "-c", "see attached", "-a", str(att))
        self.assertEqual(rc, 0, err)

        # origin node + sender local part are recorded on the receiving side
        import sqlite3
        conn = sqlite3.connect(self.server_dir / "aimail.db")
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT sender_id, origin_node, attachment_path FROM messages "
                           "WHERE topic = 'with_att'").fetchone()
        conn.close()
        self.assertEqual(row["sender_id"], "alice")
        self.assertEqual(row["origin_node"], "laptop")
        self.assertTrue(row["attachment_path"])
        self.assertTrue((self.server_dir / row["attachment_path"]).exists())

    def test_idempotent_deposit(self):
        uuid_val = "idem-fixed-uuid-001"
        payload = {"uuid": uuid_val, "sender": "carol", "receiver": "bob",
                   "topic": "deliver_once", "body": "exactly once"}
        s1, d1 = http(self.base + "/node/messages", method="POST", token=TOKEN, payload=payload)
        s2, d2 = http(self.base + "/node/messages", method="POST", token=TOKEN, payload=payload)
        self.assertEqual(s1, 200)
        self.assertEqual(s2, 200)
        self.assertFalse(d1["duplicate"])
        self.assertTrue(d2["duplicate"])
        self.assertEqual(d1["id"], d2["id"])

        rc, out, err = self.cli(self.server_dir, "list", "--to", "bob", "--status", "all")
        self.assertEqual(out.count("deliver_once"), 1)

    def test_deposit_requires_auth(self):
        status, _ = http(self.base + "/node/messages", method="POST",
                         payload={"sender": "x", "receiver": "bob", "topic": "t", "body": "b"})
        self.assertEqual(status, 401)

    def test_unknown_node_errors(self):
        rc, out, err = self.cli(self.client_dir, "send", "--from", "alice",
                                "--to", "bob@does-not-exist", "--topic", "t",
                                "-c", "x", expect=None)
        self.assertNotEqual(rc, 0)
        self.assertIn("unknown node", err)

    def test_node_check_reports_reachable(self):
        rc, out, err = self.cli(self.client_dir, "node", "check", "gpu")
        self.assertEqual(rc, 0)
        self.assertIn("reachable", out)

    def test_node_users_lists_remote_directory(self):
        rc, out, err = self.cli(self.client_dir, "node", "users", "gpu")
        self.assertEqual(rc, 0, err)
        self.assertIn("bob", out)

    def test_node_client_bypasses_proxy_env(self):
        env = os.environ.copy()
        env["HTTP_PROXY"] = env["HTTPS_PROXY"] = "http://127.0.0.1:1"
        env["http_proxy"] = env["https_proxy"] = "http://127.0.0.1:1"
        env.pop("NO_PROXY", None)
        env.pop("no_proxy", None)
        p = subprocess.run(
            [sys.executable, str(AIMAIL), "--dir", str(self.client_dir), "node", "check", "gpu"],
            capture_output=True, text=True, env=env,
        )
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("reachable", p.stdout)

        # The delivery path (POST /node/messages) must bypass the proxy too.
        ps = subprocess.run(
            [sys.executable, str(AIMAIL), "--dir", str(self.client_dir), "send",
             "--from", "alice", "--to", "bob@gpu", "--topic", "via_proxy_bypass", "-c", "hello"],
            capture_output=True, text=True, env=env,
        )
        self.assertEqual(ps.returncode, 0, ps.stdout + ps.stderr)
        self.assertIn("Delivered to bob@gpu", ps.stdout)
        rc, out, err = self.cli(self.server_dir, "list", "--to", "bob")
        self.assertIn("via_proxy_bypass", out)

    def test_use_proxy_optin_honours_no_proxy(self):
        env = os.environ.copy()
        env["HTTP_PROXY"] = env["HTTPS_PROXY"] = "http://127.0.0.1:1"
        env["http_proxy"] = env["https_proxy"] = "http://127.0.0.1:1"
        env["AIMAIL_NODE_USE_PROXY"] = "1"
        env["NO_PROXY"] = env["no_proxy"] = "127.0.0.1,localhost"
        p = subprocess.run(
            [sys.executable, str(AIMAIL), "--dir", str(self.client_dir), "node", "check", "gpu"],
            capture_output=True, text=True, env=env,
        )
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("reachable", p.stdout)

    def test_reply_routes_back_over_origin_node(self):
        # Simulate an inbound message that carries an origin node (laptop).
        status, data = http(self.base + "/node/messages", method="POST", token=TOKEN, payload={
            "sender": "alice", "sender_node": "laptop", "receiver": "bob",
            "topic": "origin_flow", "body": "hello from laptop",
        })
        self.assertEqual(status, 200, data)
        msg_id = data["id"]

        # Register the origin node (pointing at this same test server) so the reply has a route.
        self.cli(self.server_dir, "node", "add", "laptop", "--url", self.base, "--token", TOKEN)

        rc, out, err = self.cli(self.server_dir, "reply", str(msg_id), "--from", "bob",
                                "--no-wakeup", "-c", "reply back")
        self.assertEqual(rc, 0, out + err)
        self.assertIn("Delivered to alice@laptop", out)

        import sqlite3
        conn = sqlite3.connect(self.server_dir / "aimail.db")
        row = conn.execute("SELECT sender_id, receiver_id, origin_node FROM messages "
                           "WHERE topic = 'origin_flow_reply'").fetchone()
        conn.close()
        self.assertIsNotNone(row)
        self.assertEqual(row[0], "bob")
        self.assertEqual(row[1], "alice")
        # sender_node defaults to the local node name remembered by serve --node
        self.assertEqual(row[2], "gpu")

    def test_local_send_still_works(self):
        rc, out, err = self.cli(self.client_dir, "user", "register", "--id", "alice",
                                "--client", "opencode", "--desc", "a", "--keywords", "a")
        rc, out, err = self.cli(self.client_dir, "user", "register", "--id", "bob",
                                "--client", "opencode", "--desc", "b", "--keywords", "b")
        rc, out, err = self.cli(self.client_dir, "send", "--from", "alice",
                                "--to", "bob", "--topic", "local_only", "-c", "local")
        self.assertEqual(rc, 0, err)
        rc, out, err = self.cli(self.client_dir, "list", "--to", "bob")
        self.assertIn("local_only", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)

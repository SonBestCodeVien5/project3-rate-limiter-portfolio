#!/usr/bin/env python3
"""Fake Unix-socket Docker Engine tests for Console Redis fault safety."""

from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler
import json
import os
from pathlib import Path
import signal
import socketserver
import subprocess
import tempfile
import threading
import time
import unittest
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "scripts/console-redis-fault.py"
REDIS_ID = "a" * 64
API_ID = "b" * 64


class EngineState:
    def __init__(self):
        self.lock = threading.Lock()
        self.paused = False
        self.fail_unpause = False
        self.project = "project3-research-lab"
        self.namespace = "test-ns"
        self.events = []
        self.actions = []

    def event(self, action, container_id):
        item = {"Type": "container", "Action": action, "Actor": {"ID": container_id}, "timeNano": time.time_ns()}
        self.events.append(item)
        return item


class UnixServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


class RedisFaultTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.socket = self.root / "docker.sock"
        self.state = EngineState()
        test_case = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                pass

            def send_json(self, code, value):
                data = json.dumps(value).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                route = urlsplit(self.path)
                if route.path.endswith("/containers/json"):
                    self.send_json(200, [
                        {"Id": REDIS_ID, "State": "paused" if test_case.state.paused else "running", "Labels": {"com.docker.compose.project": test_case.state.project, "com.docker.compose.service": "redis"}},
                        {"Id": API_ID, "State": "running", "Labels": {"com.docker.compose.project": test_case.state.project, "com.docker.compose.service": "api1"}},
                    ])
                elif route.path.endswith(f"/containers/{REDIS_ID}/json"):
                    self.send_json(200, {"Id": REDIS_ID, "Config": {"Labels": {"com.docker.compose.project": test_case.state.project, "com.docker.compose.service": "redis"}, "Env": []}, "State": {"Status": "paused" if test_case.state.paused else "running", "Paused": test_case.state.paused}})
                elif route.path.endswith(f"/containers/{API_ID}/json"):
                    self.send_json(200, {"Id": API_ID, "Config": {"Labels": {"com.docker.compose.project": test_case.state.project, "com.docker.compose.service": "api1"}, "Env": [f"NAMESPACE={test_case.state.namespace}"]}, "State": {"Status": "running", "Paused": False}})
                elif route.path.endswith("/events"):
                    data = b"".join((json.dumps(item) + "\n").encode() for item in test_case.state.events)
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                else:
                    self.send_json(404, {"message": "not found"})

            def do_POST(self):
                action = urlsplit(self.path).path.rsplit("/", 1)[-1]
                with test_case.state.lock:
                    test_case.state.actions.append(action)
                    if action == "pause" and not test_case.state.paused:
                        test_case.state.paused = True
                        test_case.state.event("pause", REDIS_ID)
                    elif action == "unpause" and test_case.state.fail_unpause:
                        self.send_json(500, {"message": "injected unpause failure"})
                        return
                    elif action == "unpause" and test_case.state.paused:
                        test_case.state.paused = False
                        test_case.state.event("unpause", REDIS_ID)
                    else:
                        self.send_json(409, {"message": "invalid transition"})
                        return
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = UnixServer(str(self.socket), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.owner = self.root / "owner.json"
        self.events = self.root / "fault-events.txt"
        self.marker = self.root / "started"
        self.cancel = self.root / "cancel"
        self.owner.write_text(json.dumps({
            "container_id": REDIS_ID,
            "api_container_id": API_ID,
            "api_version": "1.54",
            "docker_host": f"unix://{self.socket}",
            "namespace": "test-ns",
            "project": "project3-research-lab",
            "pause_at_seconds": 10,
            "pause_for_seconds": 2,
            "paused": False,
            "pause_requested": False,
            "unpause_requested": False,
        }))

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.tmp.cleanup()

    def start(self, ago=11):
        self.marker.write_text((datetime.now(timezone.utc) - timedelta(seconds=ago)).isoformat().replace("+00:00", "Z"))

    def call(self, action, *args, timeout=7):
        return subprocess.run(["python3", str(HELPER), action, str(self.owner), str(self.events), *map(str, args)], text=True, capture_output=True, timeout=timeout)

    def test_bounded_pause_unpause_and_engine_event_timing(self):
        self.start(ago=9.9)
        run = self.call("watch", self.marker, self.cancel)
        self.assertEqual(run.returncode, 0, run.stderr)
        record = json.loads(self.owner.read_text())
        self.assertFalse(self.state.paused)
        self.assertEqual(self.state.actions.count("pause"), 1)
        self.assertEqual(self.state.actions.count("unpause"), 1)
        self.assertEqual([e["Action"] for e in record["docker_events"]], ["pause", "unpause"])
        self.assertLess(abs(record["pause_deviation_ms"]), 500)
        self.assertGreaterEqual(record["actual_pause_duration_ms"], 1750)
        self.assertLessEqual(record["actual_pause_duration_ms"], 2250)
        self.assertIn("recovery_live_verified_utc", record)

    def test_wrong_run_namespace_refuses_pause(self):
        self.start()
        record = json.loads(self.owner.read_text())
        record["namespace"] = "another-run"
        self.owner.write_text(json.dumps(record))
        run = self.call("watch", self.marker, self.cancel)
        self.assertNotEqual(run.returncode, 0)
        self.assertEqual(self.state.actions, [])
        self.assertFalse(self.state.paused)

    def test_fixed_stack_project_refuses_pause(self):
        self.start()
        self.state.project = "project3-monitoring-demo"
        run = self.call("watch", self.marker, self.cancel)
        self.assertNotEqual(run.returncode, 0)
        self.assertEqual(self.state.actions, [])
        self.assertFalse(self.state.paused)

    def test_refuses_pause_when_exact_redis_is_already_paused(self):
        self.start()
        self.state.paused = True
        run = self.call("watch", self.marker, self.cancel)
        self.assertNotEqual(run.returncode, 0)
        self.assertNotIn("pause", self.state.actions)
        self.assertTrue(self.state.paused)

    def test_cancel_before_load_start_never_contacts_engine(self):
        self.cancel.touch()
        run = self.call("watch", self.marker, self.cancel)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(self.state.actions, [])

    def test_live_teardown_guard_rejects_stale_recovery_marker(self):
        record = json.loads(self.owner.read_text())
        record.update(actual_pause_utc=utc_now(), actual_unpause_utc=utc_now(), paused=False)
        self.owner.write_text(json.dumps(record))
        self.state.paused = True
        run = self.call("teardown-safe")
        self.assertNotEqual(run.returncode, 0)
        self.assertTrue(self.state.paused)
        self.assertEqual(self.state.actions, [])

    def test_failed_unpause_keeps_teardown_guard_closed(self):
        self.state.paused = True
        self.state.fail_unpause = True
        record = json.loads(self.owner.read_text())
        record.update(paused=True, actual_pause_utc=utc_now())
        self.owner.write_text(json.dumps(record))
        recovery = self.call("recover")
        self.assertNotEqual(recovery.returncode, 0)
        guarded = self.call("teardown-safe")
        self.assertNotEqual(guarded.returncode, 0)
        self.assertTrue(self.state.paused)
        self.assertEqual(self.state.actions, ["unpause"])

    def test_parent_group_sigterm_leaves_detached_watchdog_to_recover(self):
        self.start(ago=11)
        script = f'''#!/bin/bash
trap 'touch {self.cancel}; python3 {HELPER} recover {self.owner} {self.events}; exit 143' TERM
setsid python3 {HELPER} watch {self.owner} {self.events} {self.marker} {self.cancel} >/dev/null 2>&1 &
echo $! > {self.root/'watch.pid'}
sleep 30
'''
        parent = subprocess.Popen(["bash", "-c", script], start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        pidfile = self.root / "watch.pid"
        deadline = time.time() + 3
        while time.time() < deadline and not pidfile.exists():
            time.sleep(0.01)
        self.assertTrue(pidfile.exists())
        deadline = time.time() + 3
        while time.time() < deadline and not self.state.paused:
            time.sleep(0.01)
        self.assertTrue(self.state.paused)
        os.killpg(parent.pid, signal.SIGTERM)
        parent.wait(timeout=4)
        deadline = time.time() + 5
        while time.time() < deadline and self.state.paused:
            time.sleep(0.02)
        self.assertFalse(self.state.paused)
        self.assertEqual(self.state.actions.count("pause"), 1)
        self.assertEqual(self.state.actions.count("unpause"), 1)
        guarded = self.call("teardown-safe")
        self.assertEqual(guarded.returncode, 0, guarded.stderr)


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


if __name__ == "__main__":
    unittest.main()

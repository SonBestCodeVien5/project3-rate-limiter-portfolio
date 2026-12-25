#!/usr/bin/env python3
"""Bounded, owner-checked Redis control for the existing Console research run."""

import argparse
from datetime import datetime, timezone
import fcntl
import http.client
import json
import os
from pathlib import Path
import socket
import sys
import time
from urllib.parse import urlencode


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def socket_path(record):
    host = record.get("docker_host") or os.environ.get("DOCKER_HOST", "unix:///var/run/docker.sock")
    if not host.startswith("unix://"):
        raise RuntimeError("fault control requires the local Docker Unix socket")
    path = host.removeprefix("unix://")
    if not path.startswith("/"):
        raise RuntimeError("invalid Docker Unix socket path")
    return path


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=3)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def docker_api(record, method, route):
    version = record.get("api_version", "")
    if not version or not all(part.isdigit() for part in version.split(".")) or len(version.split(".")) != 2:
        raise RuntimeError("invalid Docker Engine API version")
    connection = UnixHTTPConnection(socket_path(record))
    try:
        connection.request(method, f"/v{version}{route}", headers={"Accept": "application/json"})
        response = connection.getresponse()
        body = response.read()
        if not 200 <= response.status < 300:
            raise RuntimeError(f"Docker Engine API returned HTTP {response.status}")
        return body
    finally:
        connection.close()


def docker_json(record, method, route):
    body = docker_api(record, method, route)
    if not body:
        return None
    return json.loads(body)


def verify(record, action=None):
    project = record["project"]
    query = urlencode({"all": "1", "filters": json.dumps({"label": [f"com.docker.compose.project={project}"]})})
    containers = docker_json(record, "GET", f"/containers/json?{query}") or []
    services = {}
    for container in containers:
        labels = container.get("Labels") or {}
        if labels.get("com.docker.compose.project") != project:
            continue
        service = labels.get("com.docker.compose.service")
        if service in ("redis", "api1"):
            if service in services:
                raise RuntimeError("current research project has duplicate owner services")
            services[service] = container

    redis = services.get("redis")
    api = services.get("api1")
    if redis is None or redis.get("Id") != record["container_id"]:
        raise RuntimeError("current research project no longer owns the recorded Redis ID")
    if api is None or api.get("Id") != record["api_container_id"]:
        raise RuntimeError("current research project no longer owns the recorded API ID")

    redis_inspect = docker_json(record, "GET", f"/containers/{record['container_id']}/json")
    api_inspect = docker_json(record, "GET", f"/containers/{record['api_container_id']}/json")
    redis_labels = redis_inspect.get("Config", {}).get("Labels") or {}
    api_labels = api_inspect.get("Config", {}).get("Labels") or {}
    env = api_inspect.get("Config", {}).get("Env") or []
    if redis_labels.get("com.docker.compose.project") != project or redis_labels.get("com.docker.compose.service") != "redis":
        raise RuntimeError("recorded Redis ID has the wrong Compose project or service")
    if api_labels.get("com.docker.compose.project") != project or api_labels.get("com.docker.compose.service") != "api1":
        raise RuntimeError("recorded API ID has the wrong Compose project or service")
    if f'NAMESPACE={record["namespace"]}' not in env:
        raise RuntimeError("current API container belongs to a different run namespace")

    state = redis_inspect.get("State") or {}
    status = state.get("Status")
    paused = state.get("Paused", False)
    if status not in ("running", "paused") or paused != (status == "paused"):
        raise RuntimeError("current Redis state is not safely controllable")
    api_state = (api_inspect.get("State") or {}).get("Status")
    if action == "pause" and (status != "running" or api_state != "running"):
        raise RuntimeError("refusing to pause unless the exact run Redis and API are running")
    if action == "unpause" and api_state not in ("running", "paused", "exited"):
        raise RuntimeError("current API container is no longer part of a recoverable run")
    return {"paused": paused, "redis_status": status, "api_status": api_state}


def event(path, text):
    with path.open("a") as output:
        output.write(f"{utc()} {text}\n")
        output.flush()


def write_record(path, record):
    path.write_text(json.dumps(record, indent=2) + "\n")


def control(path, event_path, pause):
    lock = path.with_suffix(".lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        record = json.loads(path.read_text())
        state = verify(record, "pause" if pause else "unpause")
        if state["paused"] == pause:
            if pause:
                raise RuntimeError("Redis is already paused; refusing a duplicate pause")
            if record.get("pause_requested") or record.get("paused"):
                now = utc()
                record["paused"] = False
                record["pause_requested"] = False
                record["unpause_requested"] = False
                record["actual_unpause_utc"] = now
                record["unpause_observed_without_action"] = True
                record["recovery_live_verified_utc"] = now
                write_record(path, record)
                event(event_path, "unpause_verified_already_running")
            return None

        key = "pause" if pause else "unpause"
        record[f"{key}_request_started_utc"] = utc()
        record[f"{key}_request_started_monotonic"] = time.monotonic()
        record["pause_requested" if pause else "unpause_requested"] = True
        write_record(path, record)
        event(event_path, f"{key}_requested")
        docker_api(record, "POST", f"/containers/{record['container_id']}/{key}")
        completed = time.monotonic()
        completed_utc = utc()
        after = verify(record, "confirm-pause" if pause else "confirm-unpause")
        if after["paused"] != pause:
            raise RuntimeError(f"Redis state did not change after {key} request")

        record["pause_requested"] = False
        record["unpause_requested"] = False
        record["paused"] = pause
        record[f"{key}_request_return_utc"] = completed_utc
        record[f"{key}_request_duration_ms"] = round((completed - record[f"{key}_request_started_monotonic"]) * 1000, 3)
        record.pop(f"{key}_request_started_monotonic", None)
        record["actual_pause_utc" if pause else "actual_unpause_utc"] = completed_utc
        if not pause:
            record["recovery_live_verified_utc"] = completed_utc
            if record.get("pause_request_return_utc"):
                start = datetime.fromisoformat(record["pause_request_return_utc"].replace("Z", "+00:00"))
                end = datetime.fromisoformat(completed_utc.replace("Z", "+00:00"))
                record["pause_control_duration_ms"] = round((end - start).total_seconds() * 1000, 3)
        if pause and record.get("planned_pause_utc"):
            start = datetime.fromisoformat(record["planned_pause_utc"].replace("Z", "+00:00"))
            actual = datetime.fromisoformat(completed_utc.replace("Z", "+00:00"))
            record["pause_control_deviation_ms"] = round((actual - start).total_seconds() * 1000, 3)
        write_record(path, record)
        event(event_path, f"{key}_completed status=204 redis_status={after['redis_status']}")
        return completed if pause else None
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()


def docker_events(record):
    since = max(0, int(datetime.fromisoformat(record["actual_load_start_utc"].replace("Z", "+00:00")).timestamp()) - 2)
    until = int(time.time()) + 1
    filters = json.dumps({"container": [record["container_id"]], "event": ["pause", "unpause"], "type": ["container"]})
    query = urlencode({"since": str(since), "until": str(until), "filters": filters})
    body = docker_api(record, "GET", f"/events?{query}")
    result = []
    for line in body.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        if item.get("Actor", {}).get("ID") != record["container_id"]:
            continue
        if item.get("Action") not in ("pause", "unpause"):
            continue
        result.append(item)
    return result


def event_utc(time_ns):
    seconds, nanos = divmod(int(time_ns), 1_000_000_000)
    stamp = datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{stamp}.{nanos:09d}Z"


def record_docker_events(path, event_path):
    lock = path.with_suffix(".lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        record = json.loads(path.read_text())
        if record.get("docker_events_captured_utc"):
            return
        events = docker_events(record)
        by_action = {item["Action"]: item for item in events}
        record["docker_events"] = events
        record["docker_events_captured_utc"] = utc()
        pause = by_action.get("pause")
        unpause = by_action.get("unpause")
        if pause:
            record["actual_pause_utc"] = event_utc(pause["timeNano"])
            record["actual_pause_event_time_nano"] = int(pause["timeNano"])
        if unpause:
            record["actual_unpause_utc"] = event_utc(unpause["timeNano"])
            record["actual_unpause_event_time_nano"] = int(unpause["timeNano"])
        if pause and unpause:
            record["actual_pause_duration_ms"] = round((int(unpause["timeNano"]) - int(pause["timeNano"])) / 1_000_000, 3)
        if pause and record.get("planned_pause_utc"):
            planned = datetime.fromisoformat(record["planned_pause_utc"].replace("Z", "+00:00"))
            actual = datetime.fromisoformat(record["actual_pause_utc"].replace("Z", "+00:00"))
            record["pause_deviation_ms"] = round((actual - planned).total_seconds() * 1000, 3)
        write_record(path, record)
        for item in events:
            event(event_path, f"docker_event action={item['Action']} timeNano={item['timeNano']}")
    except (OSError, ValueError, KeyError, RuntimeError, http.client.HTTPException) as exc:
        record["docker_events_error"] = type(exc).__name__
        write_record(path, record)
        event(event_path, f"docker_events_incomplete error={type(exc).__name__}")
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()


def teardown_safe(path, event_path):
    lock = path.with_suffix(".lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        record = json.loads(path.read_text())
        if record.get("paused") or record.get("pause_requested") or record.get("unpause_requested"):
            raise RuntimeError("recovery record is pending; preserve the owned research project")
        state = verify(record, "unpause")
        if state["paused"]:
            raise RuntimeError("current owned Redis is paused; preserve the owned research project")
        record["recovery_live_verified_utc"] = utc()
        write_record(path, record)
        event(event_path, "teardown_guard_verified current_owner_unpaused")
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()


def recover(path, event_path):
    record = json.loads(path.read_text())
    if record.get("paused") or record.get("pause_requested") or record.get("unpause_requested") or record.get("actual_pause_utc"):
        control(path, event_path, False)
    teardown_safe(path, event_path)
    record_docker_events(path, event_path)
    teardown_safe(path, event_path)


def watch(path, marker, event_path, cancel):
    deadline = time.monotonic() + 180
    while not marker.exists():
        if cancel.exists():
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("load start notification did not arrive")
        time.sleep(0.02)
    record = json.loads(path.read_text())
    start = datetime.fromisoformat(marker.read_text().strip().replace("Z", "+00:00"))
    record["actual_load_start_utc"] = start.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    record["planned_pause_utc"] = datetime.fromtimestamp(start.timestamp() + record["pause_at_seconds"], timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    write_record(path, record)
    event(event_path, "load_start_marker_received")
    delay = max(0, start.timestamp() + record["pause_at_seconds"] - time.time())
    until = time.monotonic() + delay
    while time.monotonic() < until:
        if cancel.exists():
            return
        time.sleep(min(0.02, until - time.monotonic()))
    paused_at = control(path, event_path, True)
    try:
        until = paused_at + record["pause_for_seconds"]
        while time.monotonic() < until and not cancel.exists():
            time.sleep(min(0.01, until - time.monotonic()))
    finally:
        current = json.loads(path.read_text())
        if current.get("paused") or current.get("pause_requested") or current.get("unpause_requested"):
            recover(path, event_path)
        teardown_safe(path, event_path)
        record_docker_events(path, event_path)
        teardown_safe(path, event_path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("watch", "recover", "teardown-safe"))
    parser.add_argument("record", type=Path)
    parser.add_argument("events", type=Path)
    parser.add_argument("marker", type=Path, nargs="?")
    parser.add_argument("cancel", type=Path, nargs="?")
    args = parser.parse_args()
    try:
        if args.action == "watch":
            if args.marker is None:
                raise RuntimeError("start marker is required")
            watch(args.record, args.marker, args.events, args.cancel or args.marker.with_suffix(".cancel"))
        elif args.action == "recover":
            recover(args.record, args.events)
        else:
            teardown_safe(args.record, args.events)
    except (OSError, ValueError, KeyError, RuntimeError, http.client.HTTPException) as exc:
        event(args.events, f"fault_control_error {type(exc).__name__}")
        print(f"console-redis-fault: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

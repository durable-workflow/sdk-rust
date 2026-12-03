"""Observe a worker's drain against one disposable Native runtime."""

import argparse
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import selectors
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlsplit
from uuid import uuid4

HERE = Path(__file__).resolve().parent
CORPUS_COMMIT = "fe82fd46f1c8b10652d28a1e067d2f2a67995631"
NATIVE_VERSION = "3.35.0"
NATIVE_IMAGE = "ghcr.io/durable-workflow/server@sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0"
CASES = ("sigterm_drain", "terminal_report")


def read_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


runtime = read_module("lifecycle_runtime", HERE.parent / "cross-release-replay" / "run.py")


class Reports:
    def __init__(self):
        self.epoch = time.monotonic_ns()
        self.condition = threading.Condition()
        self.entries = []
        self.failure_waiting = threading.Event()
        self.return_report = threading.Event()

    def now(self):
        return (time.monotonic_ns() - self.epoch) // 1_000_000

    def record(self, **entry):
        with self.condition:
            self.entries.append({"elapsed_ms": self.now(), **entry})
            self.condition.notify_all()

    def wait(self, kind, timeout=10):
        with self.condition:
            def found():
                return next((row for row in self.entries if row["kind"] == kind), None)

            if not self.condition.wait_for(lambda: found() is not None, timeout=timeout):
                raise RuntimeError(f"worker did not emit {kind}")
            return found()

    def snapshot(self):
        with self.condition:
            return deepcopy(self.entries)


@contextmanager
def observed_runtime(origin, reports, hold_failure):
    address = urlsplit(origin)
    if address.hostname != "127.0.0.1" or address.port is None:
        raise ValueError("lifecycle observer requires a disposable loopback runtime")

    class Observer(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def relay(self):
            length = int(self.headers.get("Content-Length", "0"))
            if length > 1024 * 1024:
                self.send_error(413)
                return
            request = self.rfile.read(length)
            path = urlsplit(self.path).path
            activity_poll = path == "/api/worker/activity-tasks/poll"
            activity_report = path.startswith("/api/worker/activity-tasks/") and path.endswith(("/complete", "/fail"))
            if activity_poll:
                reports.record(kind="poll")
            if path.startswith("/api/worker/workflow-tasks/") and path.endswith("/complete"):
                commands = json.loads(request)["commands"]
                for command in commands:
                    if command["type"] == "schedule_activity":
                        reports.record(kind="schedule", retry_policy=command["retry_policy"])
            if activity_report and path.endswith("/fail") and hold_failure and not reports.failure_waiting.is_set():
                reports.record(kind="outcome_selected")
                reports.failure_waiting.set()
                if not reports.return_report.wait(timeout=8):
                    self.send_error(503)
                    return
            headers = {
                name: value for name, value in self.headers.items()
                if name.lower() not in {"host", "connection", "accept-encoding"}
            }
            connection = HTTPConnection(address.hostname, address.port, timeout=8)
            try:
                connection.request(self.command, self.path, body=request, headers=headers)
                reply = connection.getresponse()
                body = reply.read(1024 * 1024 + 1)
                if len(body) > 1024 * 1024:
                    self.send_error(502)
                    return
                if activity_report and 200 <= reply.status < 300:
                    selected = json.loads(request)
                    reports.record(
                        kind="outcome_recorded",
                        attempt_id=selected["activity_attempt_id"],
                        owner=selected["lease_owner"],
                    )
                self.send_response(reply.status)
                self.send_header("Content-Type", reply.getheader("Content-Type", "application/json"))
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                return
            finally:
                connection.close()

        do_POST = relay
        do_GET = relay
        do_DELETE = relay

    server = ThreadingHTTPServer(("127.0.0.1", 0), Observer)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        reports.return_report.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def observe(process, stage, timeout=15):
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        deadline = time.monotonic() + timeout
        while selector.select(timeout=max(0, deadline - time.monotonic())):
            line = process.stdout.readline()
            if not line:
                break
            row = json.loads(line)
            if row["stage"] == stage:
                return row
    raise RuntimeError(f"worker did not reach {stage}")


@contextmanager
def worker(binary, env, queue, role, control):
    process = subprocess.Popen(
        [str(binary), "worker", queue, role, role, str(control)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0,
    )
    try:
        observe(process, "ready")
        yield process
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        process.stdout.close()


def outcomes(export):
    kinds = {"ActivityCompleted": "completed", "ActivityFailed": "failed", "ActivityCancelled": "cancelled"}
    terminal = []
    for event in export["history_events"]:
        kind = kinds.get(runtime.event_kind(event))
        if kind is None:
            continue
        data = event["payload"]
        terminal.append({
            "run_id": export["workflow"]["run_id"],
            "activity_id": data["activity_execution_id"],
            "attempt_id": data["activity_attempt_id"],
            "kind": kind,
            **({"exception_type": data["exception_type"], "non_retryable": data["non_retryable"]} if kind == "failed" else {}),
        })
    return terminal


def scenario(binary, env, dimension, deadline_ms):
    terminal = dimension == "terminal_report"
    reports = Reports()
    queue = "fixture-drain-" + uuid4().hex[:10]
    mode = "failure" if terminal else "hold"
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        release = Path(folder) / "release"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports, terminal) as observer:
            worker_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with worker(binary, worker_env, queue, "driver", release), worker(binary, worker_env, queue, mode, release) as process:
                run = runtime.invoke(binary, env, "start", queue, queue)
                claim = observe(process, "callback_started")
                timeline = {"callback_started": reports.now()}
                if terminal:
                    timeline["outcome_selected"] = reports.wait("outcome_selected")["elapsed_ms"]
                timeline["sigterm"] = reports.now()
                process.terminate()
                observe(process, "drain_started")
                timeline["drain_started"] = reports.now()
                if terminal:
                    timeline["report_released"] = reports.now()
                    reports.return_report.set()
                else:
                    # Let the admitted callback span the shutdown path.
                    time.sleep(0.6)
                    release.touch()
                exit_status = process.wait(timeout=max(0.1, deadline_ms / 1000 - (reports.now() - timeline["sigterm"]) / 1000))
                timeline["exit"] = reports.now()
                later_observations = [json.loads(line) for line in process.stdout]
                callbacks = 1 + sum(row["stage"] == "callback_started" for row in later_observations)
                export = runtime.invoke(binary, env, "export", run["workflow_id"], run["run_id"])
    entries = reports.snapshot()
    completed = next((entry for entry in entries if entry["kind"] == "outcome_recorded"), None)
    attempts = sum(runtime.event_kind(event) == "ActivityRetryScheduled" for event in export["history_events"])
    if not completed or not any(runtime.event_kind(event) in ("ActivityCompleted", "ActivityFailed") for event in export["history_events"]):
        raise RuntimeError(f"{dimension}: worker exited {exit_status}, durable outcome missing, scheduled retries {attempts}")
    if completed["attempt_id"] != claim["attempt_id"] or completed["owner"] != claim["owner"]:
        raise RuntimeError("the worker reported a different attempt than the callback entered")
    if attempts:
        raise RuntimeError(f"{dimension}: scheduled {attempts} unexpected retries")
    timeline["outcome_recorded"] = completed["elapsed_ms"]
    record = {
        "run_id": run["run_id"],
        "activity_id": claim["activity_id"],
        "original_attempt": {"id": claim["attempt_id"], "owner": claim["owner"], "number": claim["number"], "callbacks": callbacks},
        "terminal_outcomes": outcomes(export),
        "timeline_ms": timeline,
    }
    if terminal:
        policy = next(row["retry_policy"] for row in entries if row["kind"] == "schedule")
        record["retry_policy"] = {
            "max_attempts": policy.get("max_attempts"),
            "non_retryable_error_types": policy.get("non_retryable_error_types", []),
        }
        record["scheduled_retries"] = attempts
    else:
        record["exit_status"] = exit_status
        record["new_polls_after_drain_starts"] = sum(
            entry["kind"] == "poll" and entry["elapsed_ms"] > timeline["drain_started"] for entry in entries
        )
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--sdk-artifact", type=Path, required=True)
    parser.add_argument("--sdk-version", required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, action="append")
    args = parser.parse_args()
    pinned = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.corpus, text=True).strip()
    if pinned != CORPUS_COMMIT:
        parser.error(f"lifecycle corpus must be checked out at {CORPUS_COMMIT}")
    lifecycle = args.corpus / "conformance" / "lifecycle"
    checker = read_module("lifecycle_receipts", lifecycle / "check_receipts.py")
    fixture = json.loads((lifecycle / "worker-lifecycle-v1.json").read_text())
    failures = json.loads((lifecycle.parent / "failures" / "failure-envelope-v1.json").read_text())
    selected = args.case or CASES
    receipt = {
        "schema": checker.SCHEMA,
        "sdk": {"name": "durable-workflow", "version": args.sdk_version, "sha256": sha256(args.sdk_artifact.read_bytes()).hexdigest()},
        "runtime": {"name": "durable-workflow/server", "version": NATIVE_VERSION, "sha256": NATIVE_IMAGE.rsplit(":", 1)[1]},
        "cases": {},
    }
    with runtime.native(NATIVE_IMAGE, "worker-lifecycle") as endpoint:
        env = {**os.environ, **endpoint}
        for case in selected:
            receipt["cases"][case] = scenario(
                args.binary.resolve(), env, case, fixture["sigterm_drain"]["exit_limit_ms"]
            )
    checker.validate(receipt, fixture, failures, selected)
    args.receipt.write_text(json.dumps(receipt, indent=2) + "\n")
    print(f"Passed {len(selected)} Rust worker lifecycle cells")


if __name__ == "__main__":
    main()

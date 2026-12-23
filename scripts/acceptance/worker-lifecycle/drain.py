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
import re
import selectors
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

HERE = Path(__file__).resolve().parent
CORPUS_COMMIT = "6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e"
# Native 3.76.0's published image index.
NATIVE_IMAGE = "ghcr.io/durable-workflow/server@sha256:4a7932369462bc6dadf3c3abc1775adda274ad9586e6b401c8ffbffaea41c7a3"
DELIVERY_CAPABILITY = "activity_delivery_release_v1"
DRAIN_CASES = ("sigterm_drain", "terminal_report")
LEASE_CASES = ("shutdown_expiry", "fenced_worker_release", "stale_report")
V1_DELIVERY_CASES = ("shutdown_deregistration", "shutdown_expiry")
CASES = (*DRAIN_CASES, "shutdown_deregistration", "cancellation_latency", *LEASE_CASES)
PROVISIONAL_CASE = "shutdown_provisional_delivery"
PROVISIONAL_EXPIRY_CASE = "shutdown_provisional_expiry"
PROVISIONAL_DELIVERY_CASES = (PROVISIONAL_CASE, PROVISIONAL_EXPIRY_CASE)
# A worker that negotiates delivery admission never starts an attempt for a
# held delivery, so the shared contract replaces the two v1 delivery cells.
PROVISIONAL_CASES = (*DRAIN_CASES, PROVISIONAL_CASE, "cancellation_latency", PROVISIONAL_EXPIRY_CASE,
                     "fenced_worker_release", "stale_report")
RECOVERY_LEASE_SECONDS = 8
# An unadmitted reservation returns to the queue on Native's own schedule.
RESERVATION_EXPIRY_SECONDS = 60


def read_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


runtime = read_module("lifecycle_runtime", HERE.parent / "cross-release-replay" / "run.py")


def reported_failure(body):
    failure = body.get("failure") or {}
    return {
        "exception_type": failure.get("type"),
        "message": failure.get("message"),
        "non_retryable": failure.get("non_retryable"),
        "details": failure.get("details"),
    }


def committed_failure(export):
    failures = [event["payload"] for event in export["history_events"]
                if runtime.event_kind(event) == "ActivityFailed"]
    if len(failures) != 1:
        raise RuntimeError("terminal_report: expected one committed activity failure")
    failure = failures[0]
    return {
        "exception_type": failure["exception_type"],
        "message": failure["message"],
        "non_retryable": failure["non_retryable"],
        "details": (failure.get("exception") or {}).get("details"),
    }


class Reports:
    def __init__(self):
        self.epoch = time.monotonic_ns()
        self.condition = threading.Condition()
        self.entries = []
        self.failure_waiting = threading.Event()
        self.return_report = threading.Event()
        self.return_claim = threading.Event()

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
def observed_runtime(origin, reports, *, hold_failure=False, hold_claim=False, lease_case=None):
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
            if lease_case == "fenced_worker_release" and path.startswith("/api/worker/activity-tasks/") and path.endswith("/renew-lease"):
                reports.record(kind="renewal_unavailable")
                self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")
                return
            if activity_poll:
                reports.record(kind="poll")
            registration = self.command == "POST" and path == "/api/worker/register"
            if path.startswith("/api/worker/workflow-tasks/") and path.endswith("/complete"):
                commands = json.loads(request)["commands"]
                for command in commands:
                    if command["type"] == "schedule_activity":
                        reports.record(kind="schedule", retry_policy=command["retry_policy"])
            hold = (path.endswith("/fail") and hold_failure) or lease_case == "stale_report"
            if activity_report and hold and not reports.failure_waiting.is_set():
                fields = {"failure": reported_failure(json.loads(request))} if hold_failure else {}
                reports.record(kind="outcome_selected", **fields)
                reports.failure_waiting.set()
                if not reports.return_report.wait(timeout=20):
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
                if activity_poll and hold_claim and reply.status == 200:
                    claim = json.loads(body).get("task")
                    if claim is not None:
                        reports.record(
                            kind="claim",
                            attempt_id=claim["activity_attempt_id"],
                            activity_id=claim["activity_execution_id"],
                            owner=claim["lease_owner"],
                            number=claim["attempt_number"],
                            provisional=claim.get("admission_required") is True,
                        )
                        if not reports.return_claim.wait(timeout=8):
                            self.send_error(503)
                            return
                if registration and reply.status in (200, 201):
                    offered = DELIVERY_CAPABILITY in (json.loads(request).get("capabilities") or [])
                    descriptor = (json.loads(body).get("server_capabilities") or {}).get(DELIVERY_CAPABILITY) or {}
                    reports.record(kind="registration", offered=offered,
                                   accepted=descriptor.get("supported") is True and descriptor.get("version") == 1)
                # Native deregisters through DELETE /api/worker/registrations/{id}
                # or POST /api/worker/registrations/{id}/deregister.
                deregistration = (
                    (self.command == "DELETE" and path.startswith("/api/worker/registrations/"))
                    or (self.command == "POST" and path.startswith("/api/worker/registrations/")
                        and path.endswith("/deregister"))
                )
                if deregistration and reply.status == 200:
                    reports.record(kind="deregistered")
                if hold_claim and path.startswith("/api/worker/activity-tasks/") and path.endswith("/release"):
                    release = json.loads(body)
                    reports.record(kind="release", status=reply.status, outcome=release.get("outcome"),
                                   attempt_id=release.get("activity_attempt_id"), owner=release.get("lease_owner"))
                if path.endswith("/request-cancellation") and 200 <= reply.status < 300:
                    reports.record(kind="request_accepted")
                if path.endswith("/deliver-cancellation") and 200 <= reply.status < 300:
                    delivery = json.loads(body)
                    if delivery.get("delivered") is True or delivery.get("reason") == "cancellation_waiting_for_activity":
                        reports.record(kind="canonical_delivery")
                if path.startswith("/api/worker/activity-tasks/") and path.endswith("/status") and reply.status == 200:
                    status = json.loads(body)
                    if status.get("cancel_requested") is True and status.get("can_continue") is False:
                        reports.record(kind="cancellation_observation", cancel_requested=True, can_continue=False)
                if activity_report:
                    selected = json.loads(request)
                    if lease_case:
                        result = json.loads(body)
                        reports.record(
                            kind="lease_report", attempt_id=selected["activity_attempt_id"],
                            exception_type=selected.get("failure", {}).get("type"),
                            recorded=result.get("recorded"), status=reply.status,
                        )
                        if lease_case == "fenced_worker_release":
                            reports.return_report.wait(timeout=8)
                    elif 200 <= reply.status < 300:
                        fields = {"failure": reported_failure(selected)} if hold_failure else {}
                        reports.record(
                            kind="outcome_recorded",
                            attempt_id=selected["activity_attempt_id"], owner=selected["lease_owner"],
                            **fields,
                        )
                self.send_response(reply.status)
                self.send_header("Content-Type", "application/json")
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
        reports.return_claim.set()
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


def read_export(binary, env, run):
    return runtime.invoke(binary, env, "export", run["workflow_id"], run["run_id"])


def wait_for_retry(binary, env, run, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        export = read_export(binary, env, run)
        retries = [
            event["payload"] for event in export["history_events"]
            if runtime.event_kind(event) == "ActivityRetryScheduled"
        ]
        if retries:
            retry, = retries
            return retry
        time.sleep(0.2)
    raise RuntimeError("the runtime did not record a retry for the original activity")


def replacement_activity(binary, env, run, queue, control, deadline_ms, *, claim_timeout=15):
    with worker(binary, env, queue, "replacement", control) as replacement:
        claim = observe(replacement, "callback_started", timeout=claim_timeout)
        export = runtime.wait_export(
            binary, env, run,
            lambda events: any(runtime.event_kind(event) == "WorkflowCompleted" for event in events),
        )
        replacement.terminate()
        if replacement.wait(timeout=deadline_ms / 1000) != 0:
            raise RuntimeError("the replacement worker did not stop cleanly")
        callbacks = 1 + sum(json.loads(line)["stage"] == "callback_started" for line in replacement.stdout)
    return attempt(claim, callbacks), export


def attempt(claim, callbacks):
    return {"id": claim["attempt_id"], "owner": claim["owner"], "number": claim["number"], "callbacks": callbacks}


def retry_record(retry):
    return {
        "attempt_id": retry["activity_attempt_id"], "activity_id": retry["activity_execution_id"],
        "reason": retry.get("retry_reason") or retry.get("exception_type"),
    }


def recover_shutdown_delivery(binary, env, deadline_ms, *, expire):
    reports = Reports()
    queue = "fixture-delivery-" + uuid4().hex[:10]
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        control = Path(folder) / "release"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports, hold_claim=True) as observer:
            original_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with worker(binary, env, queue, "driver", control):
                with worker(binary, original_env, queue, "hold", control) as original:
                    run = runtime.invoke(binary, env, "start", queue, queue)
                    claim = reports.wait("claim")
                    timeline = {"claim": claim["elapsed_ms"]}
                    if expire:
                        original.kill()
                    else:
                        timeline["sigterm"] = reports.now()
                        original.terminate()
                        observe(original, "drain_started")
                        timeline["reply_released"] = reports.now()
                    if not expire:
                        reports.return_claim.set()
                    status = original.wait(timeout=deadline_ms / 1000)
                    reports.return_claim.set()
                    original_callbacks = sum(
                        json.loads(line)["stage"] == "callback_started" for line in original.stdout
                    )
                    if expire:
                        if status != -9:
                            raise RuntimeError("the original worker did not stop on SIGKILL")
                        timeline["process_stopped"] = reports.now()
                    elif status != 0:
                        raise RuntimeError(f"the original worker exited {status}")
                if not expire:
                    timeline["deregistered"] = reports.wait("deregistered")["elapsed_ms"]
                retry = wait_for_retry(binary, env, run, 20)
                timeline["retry"] = reports.now()
                if expire:
                    # The persisted retry receipt attests that expiry occurred.
                    timeline["lease_expired"] = timeline["retry"]

                replacement, export = replacement_activity(binary, env, run, queue, control, deadline_ms)

    return {
        "run_id": run["run_id"], "activity_id": claim["activity_id"],
        "original_attempt": attempt(claim, original_callbacks),
        "replacement_attempt": replacement,
        "retry": retry_record(retry),
        "terminal_outcomes": outcomes(export), "timeline_ms": timeline,
    }


def provisional_delivery(binary, env, deadline_ms):
    reports = Reports()
    queue = "fixture-provisional-" + uuid4().hex[:10]
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        control = Path(folder) / "release"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports, hold_claim=True) as observer:
            original_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with worker(binary, env, queue, "single-attempt-driver", control):
                with worker(binary, original_env, queue, "hold", control) as original:
                    run = runtime.invoke(binary, env, "start", queue, queue)
                    claim = reports.wait("claim")
                    if not claim["provisional"]:
                        raise RuntimeError("the worker did not negotiate provisional delivery")
                    timeline = {"claim": claim["elapsed_ms"], "sigterm": reports.now()}
                    original.terminate()
                    observe(original, "drain_started")
                    timeline["drain_started"] = reports.now()
                    timeline["reply_released"] = reports.now()
                    reports.return_claim.set()
                    release = reports.wait("release")
                    if release["status"] != 200:
                        raise RuntimeError(f"the runtime refused the provisional release with status {release['status']}")
                    timeline["release_acknowledged"] = release["elapsed_ms"]
                    exit_status = original.wait(timeout=deadline_ms / 1000)
                    timeline["exit"] = reports.now()
                    original_callbacks = sum(
                        json.loads(line)["stage"] == "callback_started" for line in original.stdout
                    )

                timeline["replacement_started"] = reports.now()
                replacement, export = replacement_activity(binary, env, run, queue, control, deadline_ms)
                timeline["outcome_recorded"] = reports.now()

    history = export["history_events"]
    schedule, = (event["payload"] for event in history if runtime.event_kind(event) == "ActivityScheduled")
    return {
        "run_id": run["run_id"], "activity_id": claim["activity_id"],
        "original_attempt": attempt(claim, original_callbacks),
        "replacement_attempt": replacement,
        "release": {key: release[key] for key in ("attempt_id", "owner", "outcome")},
        "terminal_outcomes": outcomes(export),
        "max_attempts": schedule["activity"]["retry_policy"]["max_attempts"],
        "activity_starts": sum(runtime.event_kind(event) == "ActivityStarted" for event in history),
        "scheduled_retries": sum(runtime.event_kind(event) == "ActivityRetryScheduled" for event in history),
        "exit_status": exit_status, "timeline_ms": timeline,
    }


def provisional_expiry(binary, env, deadline_ms):
    """Kill the holder of an unadmitted delivery; its reservation expires."""
    reports = Reports()
    queue = "fixture-provisional-expiry-" + uuid4().hex[:10]
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        control = Path(folder) / "release"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports, hold_claim=True) as observer:
            original_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with worker(binary, env, queue, "single-attempt-driver", control):
                with worker(binary, original_env, queue, "hold", control) as original:
                    run = runtime.invoke(binary, env, "start", queue, queue)
                    claim = reports.wait("claim")
                    if not claim["provisional"]:
                        raise RuntimeError("the worker did not negotiate provisional delivery")
                    timeline = {"claim": claim["elapsed_ms"]}
                    # The held reply never reaches the worker: it neither admits
                    # nor releases the delivery.
                    original.kill()
                    if original.wait(timeout=5) != -9:
                        raise RuntimeError("the original worker did not stop on SIGKILL")
                    timeline["process_stopped"] = reports.now()
                    reports.return_claim.set()
                    original_callbacks = sum(
                        json.loads(line)["stage"] == "callback_started" for line in original.stdout
                    )
                    if any(row["kind"] == "release" for row in reports.snapshot()):
                        raise RuntimeError("the killed worker released its delivery")

                timeline["replacement_started"] = reports.now()
                replacement, export = replacement_activity(
                    binary, env, run, queue, control, deadline_ms, claim_timeout=RESERVATION_EXPIRY_SECONDS,
                )
                timeline["outcome_recorded"] = reports.now()

    history = export["history_events"]
    schedule, = (event["payload"] for event in history if runtime.event_kind(event) == "ActivityScheduled")
    return {
        "run_id": run["run_id"], "activity_id": claim["activity_id"],
        "original_attempt": attempt(claim, original_callbacks),
        "replacement_attempt": replacement,
        "terminal_outcomes": outcomes(export),
        "max_attempts": schedule["activity"]["retry_policy"]["max_attempts"],
        "activity_starts": sum(runtime.event_kind(event) == "ActivityStarted" for event in history),
        "scheduled_retries": sum(runtime.event_kind(event) == "ActivityRetryScheduled" for event in history),
        "timeline_ms": timeline,
    }


def negotiates_delivery_admission(binary, env):
    """Whether an activity worker and the runtime agree on provisional delivery."""
    reports = Reports()
    queue = "fixture-negotiation-" + uuid4().hex[:10]
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports) as observer:
            with worker(binary, {**env, "DW_REPLAY_ENDPOINT": observer}, queue, "hold", Path(folder) / "unused"):
                registration = reports.wait("registration")
    return registration["offered"] and registration["accepted"]


def lease_loss(binary, env, deadline_ms, case):
    reports = Reports()
    queue = "fixture-lease-loss-" + uuid4().hex[:10]
    stale = case == "stale_report"
    mode = "late" if stale else "hold"
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        control = Path(folder) / "stay-running"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports, lease_case=case) as observer:
            original_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with worker(binary, env, queue, "driver", control):
                with worker(binary, original_env, queue, mode, control) as original:
                    run = runtime.invoke(binary, env, "start", queue, queue)
                    claim = observe(original, "callback_started")
                    if stale:
                        reports.wait("outcome_selected")
                        original.kill()
                        original.wait(timeout=5)
                        retry = wait_for_retry(binary, env, run, 20)
                        reports.return_report.set()
                        report = reports.wait("lease_report")
                        if report["status"] != 409:
                            raise RuntimeError("the original attempt did not receive a refused report")
                    else:
                        reports.wait("renewal_unavailable")
                        report = reports.wait("lease_report", timeout=20)
                        if report["exception_type"] != "worker_lost":
                            raise RuntimeError("the worker did not release its original claim")
                        original.terminate()
                        observe(original, "drain_started")
                        reports.return_report.set()
                        if original.wait(timeout=deadline_ms / 1000) != 0:
                            raise RuntimeError("the releasing worker did not stop cleanly")
                        retry = wait_for_retry(binary, env, run, 20)
                    original_callbacks = 1 + sum(
                        json.loads(line)["stage"] == "callback_started" for line in original.stdout
                    )

                replacement, export = replacement_activity(binary, env, run, queue, control, deadline_ms)

    receipt = {
        "run_id": run["run_id"], "activity_id": claim["activity_id"],
        "original_attempt": attempt(claim, original_callbacks),
        "replacement_attempt": replacement,
        "retry": retry_record(retry),
        "terminal_outcomes": outcomes(export),
    }
    if stale:
        receipt["stale_report"] = {key: report[key] for key in ("attempt_id", "recorded")}
    else:
        receipt["retry"]["recorded"] = report["recorded"]
    return receipt


def cancellation_latency(binary, env):
    reports = Reports()
    queue = "fixture-cancellation-" + uuid4().hex[:10]
    # Cooperative status is polled every second with the SDK's five-second
    # request timeout. This fixture has a Drop marker and no async cleanup.
    budget = {
        "observation_interval_ms": 1000,
        "observation_request_timeout_ms": 5000,
        "callback_cleanup_timeout_ms": 100,
    }
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        control = Path(folder) / "leave-blocked"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports) as observer:
            worker_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with worker(binary, worker_env, queue, "cancel-driver", control), worker(binary, worker_env, queue, "cancel", control) as activity:
                run = runtime.invoke(binary, env, "start", queue, queue)
                claim = observe(activity, "callback_started")
                started = reports.now()
                acceptance = runtime.invoke(binary, worker_env, "cancel", run["workflow_id"], run["run_id"])
                if acceptance["run_id"] != run["run_id"]:
                    raise RuntimeError("cancellation accepted for another run")
                accepted = reports.wait("request_accepted")["elapsed_ms"]
                delivered = reports.wait("canonical_delivery")["elapsed_ms"]
                observe(activity, "callback_stopped", timeout=sum(budget.values()) / 1000)
                stopped = reports.now()
                observation = reports.wait("cancellation_observation")
                export = runtime.wait_export(
                    binary, env, run,
                    lambda events: any(runtime.event_kind(event) == "ActivityCancellationAcknowledged" for event in events),
                )

    return {
        "run_id": run["run_id"], "activity_id": claim["activity_id"],
        "original_attempt": {"id": claim["attempt_id"], "owner": claim["owner"], "number": claim["number"], "callbacks": 1},
        "terminal_outcomes": outcomes(export),
        "observation": {key: observation[key] for key in ("cancel_requested", "can_continue")},
        "budget_ms": budget,
        "timeline_ms": {
            "callback_started": started, "request_accepted": accepted, "canonical_delivery": delivered, "callback_stopped": stopped,
        },
    }


def scenario(binary, env, dimension, deadline_ms, *, expected_failure=None):
    terminal = dimension == "terminal_report"
    reports = Reports()
    queue = "fixture-drain-" + uuid4().hex[:10]
    mode = "failure" if terminal else "hold"
    with tempfile.TemporaryDirectory(prefix="sdk-rust-lifecycle-") as folder:
        release = Path(folder) / "release"
        with observed_runtime(env["DW_REPLAY_ENDPOINT"], reports, hold_failure=terminal) as observer:
            worker_env = {**env, "DW_REPLAY_ENDPOINT": observer}
            with (
                worker(binary, worker_env, queue, "driver", release) as driver,
                worker(binary, worker_env, queue, mode, release) as process,
            ):
                run = runtime.invoke(binary, env, "start", queue, queue)
                claim = observe(process, "callback_started")
                timeline = {"callback_started": reports.now()}
                if terminal:
                    selected = reports.wait("outcome_selected")
                    timeline["outcome_selected"] = selected["elapsed_ms"]
                    driver.terminate()
                    if driver.wait(timeout=8) != 0:
                        raise RuntimeError("the workflow worker did not stop before committing the failure")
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
                export = read_export(binary, env, run)
            if terminal:
                with worker(binary, worker_env, queue, "failure-driver", release):
                    caught = runtime.invoke(binary, env, "result", run["workflow_id"], run["run_id"])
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
        if exit_status != 0 or sum(entry["kind"] == "outcome_recorded" for entry in entries) != 1:
            raise RuntimeError("terminal_report: expected a clean drain and one accepted activity report")
        observed = {
            "selected": selected["failure"],
            "acknowledged": completed["failure"],
            "committed": committed_failure(export),
            "caught_after_restart": caught,
        }
        for stage, failure in observed.items():
            if failure != expected_failure or type(failure.get("non_retryable")) is not bool:
                raise RuntimeError(f"terminal_report: {stage} changed the fixture failure envelope")
        record["failure_envelope"] = observed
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
    parser.add_argument("--native-image", default=NATIVE_IMAGE,
                        help="immutable published Native image index (default: Native 3.76.0)")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--case", choices=(*CASES, *PROVISIONAL_DELIVERY_CASES), action="append")
    selection.add_argument("--full-matrix", action="store_true",
                           help="all seven cells, with the provisional delivery cells when the worker negotiates them")
    selection.add_argument("--provisional-matrix", action="store_true",
                           help="the seven provisional cells; refused unless the worker negotiates delivery admission")
    args = parser.parse_args()
    pinned = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.corpus, text=True).strip()
    if pinned != CORPUS_COMMIT:
        parser.error(f"lifecycle corpus must be checked out at {CORPUS_COMMIT}")
    lifecycle = args.corpus / "conformance" / "lifecycle"
    checker = read_module("lifecycle_receipts", lifecycle / "check_receipts.py")
    fixture = json.loads((lifecycle / "worker-lifecycle-v1.json").read_text())
    failures = json.loads((lifecycle.parent / "failures" / "failure-envelope-v1.json").read_text())
    image = args.native_image
    if not re.fullmatch(re.escape(runtime.NATIVE) + r"[a-f0-9]{64}", image):
        parser.error("--native-image must be an immutable published Native image index")
    receipt = {
        "schema": checker.SCHEMA,
        "sdk": {"name": "durable-workflow", "version": args.sdk_version, "sha256": sha256(args.sdk_artifact.read_bytes()).hexdigest()},
        "runtime": {"name": "durable-workflow/server", "sha256": image.rsplit(":", 1)[1]},
        "cases": {},
    }
    requested = None if args.full_matrix or args.provisional_matrix else args.case or DRAIN_CASES
    lease = RECOVERY_LEASE_SECONDS if requested is None or set(LEASE_CASES).intersection(requested) else None
    with runtime.native(image, "worker-lifecycle", activity_lease_seconds=lease) as endpoint:
        env = {**os.environ, **endpoint}
        token = Path(endpoint["DW_REPLAY_TOKEN_FILE"]).read_text().strip()
        request = Request(endpoint["DW_REPLAY_ENDPOINT"] + "/api/cluster/info", headers={
            "Authorization": "Bearer " + token,
        })
        with urlopen(request, timeout=5) as response:
            identity = json.load(response)
        if identity.get("implementation") != "rust" or identity.get("development") is not False:
            raise RuntimeError("the lifecycle matrix requires a published Native release")
        receipt["runtime"]["version"] = identity["version"]
        provisional = negotiates_delivery_admission(args.binary.resolve(), env)
        print(f"Activity delivery admission negotiated: {provisional}", flush=True)
        if args.provisional_matrix and not provisional:
            raise RuntimeError("--provisional-matrix: the worker did not negotiate activity delivery admission")
        if requested is None:
            selected = PROVISIONAL_CASES if provisional else CASES
        else:
            selected = requested
            mismatched = set(selected).intersection(V1_DELIVERY_CASES if provisional else PROVISIONAL_DELIVERY_CASES)
            if mismatched:
                raise RuntimeError(
                    f"{', '.join(sorted(mismatched))} cannot run: the worker "
                    + ("negotiates" if provisional else "does not negotiate") + " activity delivery admission"
                )
        for case in selected:
            deadline = fixture["sigterm_drain"]["exit_limit_ms"]
            if case == PROVISIONAL_CASE:
                observed = provisional_delivery(args.binary.resolve(), env, fixture[case]["exit_limit_ms"])
            elif case == PROVISIONAL_EXPIRY_CASE:
                observed = provisional_expiry(args.binary.resolve(), env, deadline)
            elif case in ("shutdown_deregistration", "shutdown_expiry"):
                observed = recover_shutdown_delivery(
                    args.binary.resolve(), env, deadline, expire=case == "shutdown_expiry",
                )
            elif case == "cancellation_latency":
                observed = cancellation_latency(args.binary.resolve(), env)
            elif case in ("fenced_worker_release", "stale_report"):
                observed = lease_loss(args.binary.resolve(), env, deadline, case)
            elif case == "terminal_report":
                shutdown = next(row for row in failures["shutdown_cases"]
                                if row["id"] == fixture[case]["shutdown_case"])
                application = next(row for row in failures["application_cases"]
                                   if row["id"] == shutdown["application_case"])
                observed = scenario(args.binary.resolve(), env, case, deadline,
                                    expected_failure=application["expected"])
            else:
                observed = scenario(args.binary.resolve(), env, case, deadline)
            receipt["cases"][case] = observed
    checker.validate(receipt, fixture, failures, selected)
    args.receipt.write_text(json.dumps(receipt, indent=2) + "\n")
    print(f"Passed {len(selected)} Rust worker lifecycle cells")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as error:
        raise SystemExit(str(error)) from None

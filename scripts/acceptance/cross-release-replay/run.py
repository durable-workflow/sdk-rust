#!/usr/bin/env python3
"""Update the Server and the Rust SDK while runs are open, and compare what they do."""

import argparse
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import subprocess
import tempfile
import time
from urllib.request import urlopen
from uuid import uuid4

NATIVE = "ghcr.io/durable-workflow/server@sha256:"
REORDER = "reorder-after-restart"
FAMILY_TRIGGER = {
    "signal-wait": ("signal", "input", "SignalWaitOpened"),
    "update-wait": ("update", "record", "ConditionWaitOpened"),
}
ACTIVITY_OPTIONS = (
    "queue", "local_activity", "retry_policy", "cancellation_policy", "start_to_close_timeout",
    "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
)


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def docker(*args, check=True):
    return subprocess.run(
        ["docker", *args], text=True, capture_output=True, check=check, timeout=25,
    ).stdout.strip()


@contextmanager
def native(image, purpose="release-replay", *, activity_lease_seconds=None, data=None):
    """A Server on a loopback port. With `data`, its database outlives it in that directory."""
    name = f"sdk-rust-{purpose}-" + uuid4().hex[:12]
    lease_setting = (
        ("-e", f"DW_ACTIVITY_TASK_TIMEOUT={activity_lease_seconds}")
        if activity_lease_seconds is not None else ()
    )
    store = ("-v", f"{data}:/fixture") if data else (
        "--tmpfs", f"/fixture:rw,size=100m,uid={os.getuid()},gid={os.getgid()},mode=0700")
    with tempfile.TemporaryDirectory(prefix=name + "-") as directory:
        token_file = Path(directory) / "token"
        token_file.write_text("fixture-" + secrets.token_hex(24))
        token_file.chmod(0o600)
        user = f"{os.getuid()}:{os.getgid()}"
        try:
            docker(
                "run", "-d", "--rm", "--init", "--name", name, "--user", user,
                "--cpus", "1.5", "--memory", "1g", "--pids-limit", "256",
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "-p", "127.0.0.1::8080",
                *store, "--mount", f"type=bind,src={token_file},dst=/fixture-token,readonly",
                "-e", "DB_CONNECTION=sqlite", "-e", "DB_DATABASE=/fixture/server.sqlite",
                *lease_setting,
                "--entrypoint", "/bin/sh", image, "-ec",
                'DW_AUTH_TOKEN=$(cat /fixture-token); export DW_AUTH_TOKEN; '
                'exec /usr/local/bin/durable-workflow-server',
            )
            address = docker("port", name, "8080/tcp")
            if not re.fullmatch(r"127\.0\.0\.1:[0-9]+", address):
                raise RuntimeError("Native must be published to an isolated loopback port")
            endpoint = f"http://{address}"
            deadline = time.monotonic() + 30
            while True:
                try:
                    with urlopen(endpoint + "/api/ready", timeout=1):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("disposable Native failed to become ready") from None
                    time.sleep(0.2)
            yield {
                "DW_REPLAY_ENDPOINT": endpoint,
                "DW_REPLAY_TOKEN_FILE": str(token_file),
            }
        finally:
            docker("stop", "-t", "4", name, check=False)
            deadline = time.monotonic() + 8
            while docker("ps", "-aq", "--filter", f"name=^{name}$"):
                if time.monotonic() >= deadline:
                    raise RuntimeError("disposable Native container was not removed")
                time.sleep(0.2)


def invoke(binary, env, *args):
    response = subprocess.run(
        [str(binary), *args], text=True, capture_output=True, env=env, timeout=20,
    )
    if response.returncode:
        message = response.stderr.strip()
        if token := env.get("DW_REPLAY_TOKEN_FILE"):
            message = message.replace(Path(token).read_text(), "[redacted]")
        raise RuntimeError(f"fixture {args[0]} returned {response.returncode}: {message}")
    return json.loads(response.stdout)


def read_worker_line(stream):
    with selectors.DefaultSelector() as ready:
        ready.register(stream, selectors.EVENT_READ)
        if not ready.select(timeout=20):
            raise RuntimeError("fixture worker did not return its expected observation")
        return stream.readline()


@contextmanager
def worker(binary, env):
    worker_id = "replay-" + uuid4().hex[:12]
    with subprocess.Popen(
        [str(binary), "worker"], env={**env, "DW_REPLAY_WORKER_ID": worker_id},
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    ) as process:
        try:
            if read_worker_line(process.stdout) != b"registered\n":
                raise RuntimeError(f"{worker_id} did not register the fixture workflows")
            yield worker_id, process.stdout
            if process.poll() is not None:
                raise RuntimeError(f"{worker_id} exited before the handoff")
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)


def wait_export(binary, env, run, predicate):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        export = invoke(binary, env, "export", run["workflow_id"], run["run_id"])
        if export["workflow"]["run_id"] != run["run_id"]:
            raise RuntimeError("history export changed the run identity")
        events = export["history_events"]
        if predicate(events):
            return export
        if any(event_kind(event) == "WorkflowFailed" for event in events):
            raise RuntimeError(f"{run['workflow_id']} failed before the expected replay checkpoint")
        time.sleep(0.2)
    raise RuntimeError(
        f"{run['workflow_id']} timed out waiting for the expected history: "
        f"{[event_kind(event) for event in events]}"
    )


def event_kind(event):
    return event.get("event_type") or event["type"]


def event_is(event, event_type, name=None):
    return event_kind(event) == event_type and (
        name is None or event["payload"].get("signal_name") == name
    )


def prepare(binary, env, family):
    run = invoke(binary, env, "start", family, f"{family}-{uuid4().hex[:10]}")
    if family in FAMILY_TRIGGER:
        command, name, checkpoint = FAMILY_TRIGGER[family]
        wait_export(binary, env, run, lambda events: any(event_is(event, checkpoint) for event in events))
        if command == "signal":
            invoke(binary, env, command, run["workflow_id"], run["run_id"], name)
        else:
            invoke(binary, env, command, run["workflow_id"])
    prefix = wait_export(binary, env, run, lambda events: any(
        event_is(event, "SignalWaitOpened", "resume") for event in events
    ))
    return run, prefix


def finish(binary, env, run):
    invoke(binary, env, "signal", run["workflow_id"], run["run_id"], "resume")
    return wait_export(binary, env, run, lambda events: any(
        event_is(event, "WorkflowCompleted") for event in events
    ))


def options(payload, names):
    return {name: payload[name] for name in names if name in payload}


def authored_command(kind, payload, children):
    if kind == "ActivityScheduled":
        activity = payload["activity"]
        return "schedule_activity", {
            "activity_type": payload["activity_type"],
            "arguments": activity["arguments"],
            "options": options(activity, ACTIVITY_OPTIONS),
        }
    if kind == "TimerScheduled" and payload.get("timer_kind") != "condition_timeout":
        return "start_timer", {"delay_seconds": payload["delay_seconds"]}
    if kind == "SignalWaitOpened":
        return "open_signal_wait", {
            "name": payload["signal_name"], "options": options(payload, ("timeout_seconds",)),
        }
    if kind == "ConditionWaitOpened":
        return "open_condition_wait", {
            "name": payload["condition_key"],
            "predicate": payload["condition_definition_fingerprint"],
            "options": options(payload, ("timeout_seconds", "condition_wait_occurrence_id",
                                        "condition_wait_resolution_clock_policy")),
        }
    if kind == "VersionMarkerRecorded":
        return "record_version_marker", {
            "marker_id": payload["change_id"], "version": payload["version"],
            "options": options(payload, ("min_supported", "max_supported")),
        }
    if kind == "ChildWorkflowScheduled":
        child = children[payload["child_workflow_run_id"]]
        arguments = child["payloads"]["arguments"]["data"]
        return "start_child_workflow", {
            "workflow_type": payload["child_workflow_type"], "arguments": {
                "codec": child["payloads"]["codec"], "blob": arguments,
            } if isinstance(arguments, str) else arguments,
            "options": {"queue": child["workflow"]["queue"], **options(
                payload, ("retry_policy", "parent_close_policy", "cancellation_policy", "timeout_policy"),
            )},
        }
    if kind == "UpdateCompleted" and "result" in payload:
        return "complete_update", {"name": payload["update_name"], "result": payload["result"]}
    if kind == "WorkflowCompleted":
        return "complete_workflow", {"result": payload["output"]}
    return None


def decision_record(export, binary, env):
    boundaries = {}
    decisions = {}
    children = {}
    checkpoint = None
    terminal = None
    for event in export["history_events"]:
        payload = event["payload"]
        history_sequence = event["sequence"]
        task_id = payload.get("task", {}).get("id")
        boundary = boundaries.setdefault(task_id, history_sequence - 1) if task_id else history_sequence - 1
        kind = event_kind(event)
        if kind == "ChildWorkflowScheduled":
            run_id = payload["child_workflow_run_id"]
            children[run_id] = invoke(binary, env, "export", payload["child_workflow_instance_id"], run_id)
        if command := authored_command(kind, payload, children):
            command_type, authored = command
            decisions.setdefault(boundary, []).append({
                "sequence": payload.get("sequence"), "command_type": command_type, "authored": authored,
            })
        if event_is(event, "SignalWaitOpened", "resume"):
            checkpoint = history_sequence
        if kind == "WorkflowCompleted":
            terminal = {"status": "completed", "result": payload["output"]}
    if checkpoint is None or terminal is None or not any(boundary >= checkpoint for boundary in decisions):
        raise RuntimeError("the recorded run needs a persisted checkpoint, later decisions and terminal result")
    return {
        "checkpoint_history_sequence": checkpoint,
        "decisions": [
            {"index": index, "history_sequence": boundary, "commands": commands}
            for index, (boundary, commands) in enumerate(decisions.items(), start=1)
        ],
        "terminal": terminal,
    }


def assert_replay(binary, history, expected):
    report = invoke(binary, {}, "replay", str(history))
    commands = [{"type": "complete_workflow", "result": expected["terminal"]["result"]}]
    after_checkpoint = [
        command for decision in expected["decisions"]
        if decision["history_sequence"] >= expected["checkpoint_history_sequence"]
        for command in decision["commands"]
    ]
    if [command["command_type"] for command in after_checkpoint] != ["schedule_activity", "complete_workflow"]:
        raise RuntimeError(f"unexpected post-checkpoint commands in {history.name}")
    activity = options(after_checkpoint[0]["authored"], ("activity_type", "arguments"))
    if not report.get("completed") or report["commands"] != commands or report["after_checkpoint_activity"] != activity:
        raise RuntimeError(f"offline replay changed post-checkpoint decisions in {history.name}")


def checked_history(directory, filename, digest):
    path = directory / filename
    if sha256(path.read_bytes()).hexdigest() != digest:
        raise RuntimeError(f"retained replay checksum differs for {filename}")
    return path


def authored(record):
    """The commands without their options, for which replay uses the recorded ones."""
    return [(command["command_type"], command["sequence"],
             {name: part for name, part in command["authored"].items() if name != "options"})
            for decision in record["decisions"] for command in decision["commands"]
            if command["command_type"] != "resolve_condition_wait"]  # Only in the sets up to 6.16.0.


def assert_retained_replay(binary, directory, retained, families):
    for family in families:
        expected = retained["cases"][family]
        history = checked_history(directory, f"{family}.json", expected["sha256"])
        assert_replay(binary, history, expected)
    control = retained["controls"][REORDER]
    path = checked_history(directory, f"controls/{REORDER}.json", control["sha256"])
    history = json.loads(path.read_text())
    actual = reorder_mismatch(history, invoke(binary, {}, "replay", str(path)).get("failure"))
    if actual != control["expected"]:
        raise RuntimeError("offline refusal differs from the retained diagnostic")


def reorder_control(history):
    events = deepcopy(history["history_events"])
    completed = [event for event in events if event_is(event, "ActivityCompleted")][:2]
    first, second = completed
    if first["payload"]["sequence"] != 1 or second["payload"]["sequence"] != 2:
        raise RuntimeError("reorder control requires the fixed sequential activity pair")
    replacement = second["payload"]["result"]
    if replacement == first["payload"]["result"]:
        raise RuntimeError("the reorder control needs distinguishable activity results")
    first["payload"]["result"] = replacement
    scheduled = next(event for event in events if (
        event_is(event, "ActivityScheduled") and event["payload"]["sequence"] == 2
    ))
    control = {
        "schema": "durable-workflow.cross-release-replay-control.v1",
        "history_events": events,
    }
    expected = {
        "type": "workflow_history_shape_mismatch",
        "history_sequence": scheduled["sequence"],
        "recorded": "schedule_activity",
        "replayed": "start_timer",
    }
    return control, expected, replacement


def reorder_mismatch(history, failure):
    expected = {
        "reason": "recorded_command_mismatch", "sequence": 2,
        "expected": "activity", "actual": "timer",
    }
    if failure != expected:
        raise RuntimeError(f"reorder control did not refuse the recorded activity: {failure}")
    scheduled = next(event for event in history["history_events"] if (
        event_is(event, "ActivityScheduled") and event["payload"]["sequence"] == failure["sequence"]
    ))
    command = {"activity": "schedule_activity", "timer": "start_timer"}
    return {
        "type": "workflow_history_shape_mismatch",
        "history_sequence": scheduled["sequence"],
        "recorded": command[failure["expected"]],
        "replayed": command[failure["actual"]],
    }


def leave(binary, env, families):
    """Leaves one open run for each family, and one for the exchanged results."""
    with worker(binary, env) as (name, _):
        return name, {family: prepare(binary, env, family) for family in [*families, REORDER]}


def take_over(binary, env, families, left, directory):
    """Ends every run that another worker left open."""
    previous, runs = left
    records = {}
    with worker(binary, env) as (replacement, _):
        for family in families:
            run, prefix = runs[family]
            export = finish(binary, env, run)
            events, held = export["history_events"], prefix["history_events"]
            if events[:len(held)] != held:
                raise RuntimeError(f"{family} changed the history that was recorded before")
            if any(event["payload"]["task"]["lease_owner"] != replacement for event in events[len(held):]
                   if event_kind(event) in ("ActivityScheduled", "WorkflowCompleted")):
                raise RuntimeError(f"{family} wasn't ended by the new worker")
            records[family] = decision_record(export, binary, env)
            history = directory / f"{family}.json"
            write_json(history, export)
            write_json(directory / f"{family}.decisions.json", records[family])
            assert_replay(binary, history, records[family])
            write_json(directory / f"{family}.receipt.json", {
                "run_id": run["run_id"], "previous_worker": previous, "worker": replacement,
                "checkpoint_history_sequence": records[family]["checkpoint_history_sequence"],
            })
            print(f"{directory.name} {family}: went on and replays", flush=True)
    return records


def refuse_exchanged_results(binary, env, left, directory):
    """A run whose first activity has another result has to stop at the second activity."""
    run, prefix = left[1][REORDER]
    control, expected, replacement = reorder_control(prefix)
    (directory / "controls").mkdir()
    path = directory / "controls" / f"{REORDER}.json"
    write_json(path, control)
    replayed = invoke(binary, {}, "replay", str(path))
    offline = reorder_mismatch(control, replayed.get("failure"))
    with tempfile.TemporaryDirectory(prefix="sdk-rust-reorder-value-") as temporary:
        value = Path(temporary) / "result.json"
        write_json(value, replacement)
        with worker(binary, {**env, "DW_REPLAY_CONTROL_RESULT": str(value)}) as (_, stream):
            invoke(binary, env, "signal", run["workflow_id"], run["run_id"], "resume")
            line = read_worker_line(stream)
            if not line.startswith(b"control "):
                raise RuntimeError("the worker went on with exchanged results")
            live = json.loads(line.removeprefix(b"control "))
    if offline != expected or live != replayed["message"]:
        raise RuntimeError(f"exchanged results: expected {expected}, offline {replayed}, live {live}")
    write_json(directory / f"{REORDER}.expected.json", expected)
    write_json(directory / f"{REORDER}.receipt.json", {"run_id": run["run_id"], "offline": offline, "live": live})
    print(f"{directory.name} {REORDER}: refused offline and by the worker", flush=True)
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-image", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--contract", type=Path, required=True)
    parser.add_argument("--retained", type=Path, required=True)
    parser.add_argument("--predecessor", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    families = json.loads(args.contract.read_text())["families"]
    old, new = args.predecessor.resolve(), args.candidate.resolve()
    retained = json.loads((args.retained / "manifest.json").read_text())
    assert_retained_replay(new, args.retained, retained, families)
    upgraded, current = args.out / "upgraded", args.out / "current"
    upgraded.mkdir(parents=True)
    current.mkdir()
    with tempfile.TemporaryDirectory(prefix="sdk-rust-replay-") as data:
        with native(args.previous_image, data=data) as env:
            left = leave(old, env, families)
        with native(args.image, data=data) as env:
            for directory in (upgraded, current):
                if directory == current:
                    left = leave(new, env, families)
                records = take_over(new, env, families, left, directory)
                for family in families:
                    if authored(records[family]) != authored(retained["cases"][family]):
                        raise RuntimeError(f"{directory.name} {family} sent other commands than the previous release")
                refused = refuse_exchanged_results(new, env, left, directory)
                if refused != retained["controls"][REORDER]["expected"]:
                    raise RuntimeError("exchanged results are reported differently than by the previous release")


if __name__ == "__main__":
    main()

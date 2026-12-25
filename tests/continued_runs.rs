//! Runs that go on after an upgrade or with changed code, and cancelled ones.
//! `changed-options` is shared with the other SDKs: `conformance/continued-runs`
//! in `durable-workflow/.github` describes it.
//!
//! Delete a file here once the Server that recorded it is older than the
//! previous release.
use durable_workflow::testing::{ReplayReport, WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{json, Client, Value, Worker};

#[path = "continued_runs/mod.rs"]
mod workflows;

const DONE: &str = "wwHioz3/VYAiNwoIZG9uZQ==";

fn replay(name: &str, events: usize, changed: bool) -> ReplayReport {
    let path = format!(
        "{}/tests/fixtures/continued-runs/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut export: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    export["history_events"]
        .as_array_mut()
        .unwrap()
        .truncate(events);
    let history = WorkflowHistory::from_export(export).unwrap();
    let worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "continued-runs");
    WorkflowEnvironment::from_worker(workflows::register(worker, changed))
        .replay(&history)
        .unwrap_or_else(|error| panic!("{name}, {events} events: {error}"))
}

/// Replays `waiting` events each time, where the run waits, and then `all`.
fn continues(name: &str, waiting: &[usize], all: usize, changed: bool) {
    for events in waiting {
        let report = replay(name, *events, changed);
        assert!(!report.completed, "{name}, {events} events");
        assert_eq!(report.commands, Vec::<Value>::new(), "{name}, {events}");
    }
    let report = replay(name, all, changed);
    assert!(report.completed, "{name}");
    assert_eq!(report.commands.len(), 1, "{name}");
    assert_eq!(report.commands[0]["type"], json!("complete_workflow"));
    assert_eq!(report.commands[0]["result"]["blob"], json!(DONE), "{name}");
}

#[test]
fn changed_options_of_activities_children_timers_and_scopes() {
    for changed in [false, true] {
        continues("changed-options", &[3, 6, 9, 12], 14, changed);
    }
}

#[test]
fn changed_options_of_conditions_races_and_groups() {
    for changed in [false, true] {
        continues("changed-waits", &[4, 8, 13, 18, 21, 22], 25, changed);
    }
}

/// The run of sdk-rust#752 stood still from the ninth event on.
#[test]
fn a_started_receive_gets_a_message_that_came_during_another_step() {
    continues("started-receive", &[4, 9], 10, false);
}

/// The runs of sdk-rust#754 stood still after the ninth event.
#[test]
fn the_workflow_goes_on_after_it_started_a_step_in_a_cancelled_scope() {
    continues("started-in-a-cancelled-scope-awaits", &[9], 18, false);
    continues("started-in-a-cancelled-scope-leaves", &[9], 15, false);
}

#[test]
fn cancelled_runs_clean_up_again() {
    for name in [
        "held-alone",
        "held-race",
        "held-scope",
        "held-scope-race",
        "shielded-race",
        "shielded-group",
        "run-cancelled-before-a-true-condition",
        "true-condition-in-a-cancelled-scope",
        "scope-cancelled-in-a-shield",
        "scope-cancelled-in-a-shielded-cleanup",
        "run-cancelled-in-a-shielded-scope",
    ] {
        let last = replay(name, usize::MAX, false);
        assert!(last.completed, "{name}");
        let commands: Vec<_> = last
            .commands
            .iter()
            .map(|command| &command["type"])
            .collect();
        assert_eq!(commands, ["complete_workflow"], "{name}");
    }
}

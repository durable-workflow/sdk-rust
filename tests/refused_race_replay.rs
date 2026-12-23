//! What the worker answers to a signal that leaves a race's condition with a
//! time limit false (sdk-rust#702).

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{Client, Error, Value, Worker};

mod refused_race;

/// The condition's new opening after the run's `refusal`th signal.
fn opened_again(fixture: &str, refusal: usize) -> Value {
    let path = format!(
        "{}/tests/fixtures/replay-regressions/{fixture}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut export = fixture["history_export"].clone();
    let events = fixture["history"].as_array().unwrap();
    let signal = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event["type"] == "SignalReceived")
        .nth(refusal)
        .unwrap()
        .0;
    export["history_events"] = events[..=signal].into();

    let queue = fixture["workflow"]["task_queue"].as_str().unwrap();
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), queue)
        .cooperative_cancellation(true);
    refused_race::register(&mut worker);
    // The history ends before the opening, so replay reports it.
    let next = WorkflowEnvironment::from_worker(worker)
        .replay(&WorkflowHistory::from_export(export).unwrap())
        .unwrap_err();
    let Error::NonDeterministicReplay(failure) = next else {
        panic!("{next}")
    };
    assert_eq!(failure.reason, "unrecorded_command");
    let opening: Value = serde_json::from_str(&failure.actual.unwrap()).unwrap();
    assert_eq!(opening["type"], "open_condition_wait");
    opening
}

#[test]
fn a_refusal_keeps_the_deadline_of_the_first_opening() {
    let opening = opened_again("limited-condition-in-a-race-after-a-refusal", 0);
    assert_eq!(opening["deadline_policy"], "occurrence");
    assert_eq!(opening["condition_wait_timeout_budget_seconds"], 8);
    assert!(
        opening["timeout_seconds"].as_u64().unwrap() < 8,
        "{opening}"
    );
}

/// The Server refuses another limit, or a deadline that the first opening
/// didn't fix.
#[test]
fn a_race_from_an_earlier_release_goes_on_as_it_began() {
    for refusal in [0, 1] {
        let opening = opened_again("limited-condition-in-a-race-that-started-again", refusal);
        assert_eq!(opening["timeout_seconds"], 8);
        assert_eq!(opening.get("deadline_policy"), None);
        assert_eq!(opening.get("condition_wait_timeout_budget_seconds"), None);
    }
}

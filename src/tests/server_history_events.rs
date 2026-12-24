//! The Server's list of history event types, against the types that replay
//! knows. Replay passes over an event of a type it doesn't know. That is right
//! for news about a run, and wrong for an event that changes what the workflow
//! does. So each type has a decision here, and CI also compares with the list
//! on the Server's main branch: a new type fails until someone has decided.

use super::*;

/// The types that replay passes over, and why.
const PASSED_OVER: &[(&str, &str)] = &[
    // News about an open run, which authors nothing.
    ("StartRejected", "a duplicate start that the Server refused"),
    ("RepairRequested", "a repair leaves the steps as they are"),
    (
        "WorkflowTimeoutCleanupStarted",
        "the cancellation request that comes with it starts the cleanup",
    ),
    (
        "ActivityCancellationAcknowledged",
        "the activity's cancellation decides the step",
    ),
    ("ChildCancellationResolved", "the child's outcome follows"),
    // Recorded with a run's outcome or after it, where replay has ended.
    ("CancelRequested", "the outcome follows"),
    ("TerminateRequested", "the outcome follows"),
    ("ParentClosePolicyApplied", "recorded after the outcome"),
    ("ParentClosePolicyFailed", "recorded after the outcome"),
    (
        "ParentCloseCancellationRequested",
        "recorded after the outcome",
    ),
    ("SignalRejected", "recorded after the outcome"),
    ("ArchiveRequested", "recorded after the outcome"),
    ("WorkflowArchived", "recorded after the outcome"),
    // Recorded only for something that this SDK doesn't author.
    (
        "ChildWorkflowAwaited",
        "no step awaits a child through a selection handle",
    ),
    (
        "FailureHandled",
        "only in runs imported from the PHP package",
    ),
    (
        "ActivityOutcomeRejected",
        "only in runs imported from the PHP package",
    ),
    (
        "ServiceOperationScheduled",
        "only in runs imported from the PHP package",
    ),
    (
        "SelectionCandidateReady",
        "the Server's own; SelectionResolved names the winner",
    ),
    // Only in a schedule's own history.
    ("ScheduleCreated", "a schedule's history"),
    ("SchedulePaused", "a schedule's history"),
    ("ScheduleResumed", "a schedule's history"),
    ("ScheduleUpdated", "a schedule's history"),
    ("ScheduleDeleted", "a schedule's history"),
    ("ScheduleTriggerSkipped", "a schedule's history"),
];

fn sources(directory: &std::path::Path, found: &mut String) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name != "tests") {
                sources(&path, found);
            }
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let text = std::fs::read_to_string(&path).unwrap();
            // The crate's inline tests name types that replay doesn't.
            found.push_str(text.split("\n#[cfg(test)]\nmod tests {").next().unwrap());
        }
    }
}

#[test]
fn every_type_the_server_records_is_handled_or_passed_over_on_purpose() {
    let listed = std::env::var("SERVER_HISTORY_EVENTS").map_or_else(
        |_| include_str!("fixtures/server-history-event-types.json").to_owned(),
        |path| std::fs::read_to_string(path).unwrap(),
    );
    let listed: Value = serde_json::from_str(&listed).unwrap();
    let types = listed["types"]
        .as_array()
        .or_else(|| listed["$defs"]["historyEventType"]["enum"].as_array())
        .unwrap();
    assert!(types.len() >= 80);
    let mut source = String::new();
    sources(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut source,
    );
    let mut wrong = Vec::new();
    for kind in types.iter().map(|kind| kind.as_str().unwrap()) {
        let passed_over = PASSED_OVER.iter().any(|(name, _)| *name == kind);
        match (source.contains(&format!("\"{kind}\"")), passed_over) {
            (false, false) => wrong.push(format!("{kind}: decide what replay does with it")),
            (true, true) => wrong.push(format!("{kind}: the source names it now")),
            _ => {}
        }
    }
    for (kind, _) in PASSED_OVER {
        if !types.iter().any(|listed| listed == kind) {
            wrong.push(format!("{kind}: the Server doesn't record it"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

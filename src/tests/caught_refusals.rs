//! A step that the SDK refuses before it sends anything is not in the history. A
//! workflow that catches the error and goes on has its next step at that place.

use super::*;

/// The characters that the Server takes from the ends of a text field, from
/// `trimmed` in its `src/runtime/validation.rs` (3.77.1).
const TRIMMED: [u32; 65] = [
    0x00, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x20, 0x85, 0xa0, 0xad, 0x34f, 0x61c, 0x115f, 0x1160,
    0x1680, 0x17b4, 0x17b5, 0x180e, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007,
    0x2008, 0x2009, 0x200a, 0x200b, 0x200c, 0x200d, 0x200e, 0x200f, 0x2028, 0x2029, 0x202f, 0x205f,
    0x2060, 0x2061, 0x2062, 0x2063, 0x2064, 0x2065, 0x206a, 0x206b, 0x206c, 0x206d, 0x206e, 0x206f,
    0x2800, 0x3000, 0x3164, 0xfeff, 0xffa0, 0x1d159, 0x1d173, 0x1d174, 0x1d175, 0x1d176, 0x1d177,
    0x1d178, 0x1d179, 0x1d17a, 0xe0020,
];

#[test]
fn the_ends_of_a_condition_key_lose_the_characters_that_the_server_takes() {
    let taken: Vec<u32> = ('\0'..=char::MAX)
        .filter(|ch| as_recorded(&format!("{ch}key{ch}")) == "key")
        .map(u32::from)
        .collect();
    assert_eq!(taken, TRIMMED);
}

#[test]
fn a_condition_is_known_by_the_key_that_the_server_records() {
    let opened = json!({"sequence": 1, "condition_wait_id": "wait", "condition_key": "paid",
        "condition_definition_fingerprint": "v1"});
    for key in [" paid ", "paid\u{200b}", "\u{feff}paid\n"] {
        let ctx = workflow_context(vec![history_event("ConditionWaitOpened", opened.clone())]);
        let options = ConditionWaitOptions::new(key, "v1\u{200b}");
        let mut wait = Box::pin(ctx.wait_condition(options, || Ok(false)));
        let mut cx = TaskContext::from_waker(noop_waker_ref());
        assert!(wait.as_mut().poll(&mut cx).is_pending(), "{key:?}");
        assert!(ctx.take_commands().unwrap().is_empty(), "{key:?}");
    }
}

/// The Server refuses it, and the run waits for corrected code.
#[test]
fn a_key_with_only_invisible_characters_does_not_end_the_run() {
    let options = ConditionWaitOptions::new("\u{200b}", "\u{200b}");
    assert!(options.validate().is_ok());
}

const REFUSED: [&str; 9] = [
    "queue",
    "execution timeout",
    "run timeout",
    "attempts",
    "empty policy",
    "endpoint",
    "service",
    "operation",
    "namespace",
];

async fn refused(ctx: &WorkflowContext, case: &str) -> Result<()> {
    let blank = |field: &str, value: &'static str| if field == case { " " } else { value };
    let policy = |max_attempts| ChildWorkflowRetryPolicy {
        max_attempts,
        ..Default::default()
    };
    let mut child = ChildWorkflowOptions::new(blank("queue", "children"));
    match case {
        "execution timeout" => child.execution_timeout_seconds = Some(0),
        "run timeout" => child.run_timeout_seconds = Some(0),
        "attempts" => child.retry_policy = Some(policy(Some(0))),
        "empty policy" => child.retry_policy = Some(policy(None)),
        "queue" => {}
        _ => {
            let options = NexusServiceOptions {
                target_namespace: Some(blank("namespace", "default").to_owned()),
                ..Default::default()
            };
            return ctx
                .call_nexus_service_with_options(
                    blank("endpoint", "endpoint"),
                    blank("service", "service"),
                    blank("operation", "operation"),
                    options,
                    json!([]),
                )
                .await
                .map(drop);
        }
    }
    ctx.start_child_workflow("child", child, json!([]))
        .await
        .map(drop)
}

fn run(case: &'static str, caught: bool, history: Vec<HistoryEvent>) -> Result<Vec<Value>> {
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    worker.register_workflow("refused", move |ctx, _| async move {
        let error = match refused(&ctx, case).await {
            Err(error) if caught => error.to_string(),
            other => return other.map(|()| Value::Null),
        };
        Ok(json!([error, ctx.side_effect(|| 1)?]))
    });
    worker.execute_workflow_task(workflow_task("refused", history, DEFAULT_CODEC))
}

#[test]
fn a_workflow_that_catches_a_refused_step_replays() {
    let recorded = json!({"sequence": 1, "result": fixture_envelope(json!(1))});
    let recorded = history_event("SideEffectRecorded", recorded);
    for case in REFUSED {
        let first = run(case, true, Vec::new()).unwrap();
        assert_eq!(first[0]["type"], "record_side_effect", "{case}");
        let replayed = run(case, true, vec![recorded.clone()]).unwrap();
        assert_eq!(replayed.len(), 1, "{case}");
        assert_eq!(replayed[0]["type"], "complete_workflow", "{case}");
        assert_eq!(replayed[0]["result"], first[1]["result"], "{case}");
        // Code that got such a step only later doesn't end the open run.
        let changed = run(case, false, vec![recorded.clone()]);
        assert!(
            matches!(changed, Err(Error::NonDeterministicReplay(_))),
            "{case}: {changed:?}"
        );
    }
}

#[test]
fn a_recorded_child_keeps_its_options() {
    for case in ["queue", "run timeout", "attempts", "empty policy"] {
        let scheduled = json!({"sequence": 1, "child_call_id": "call",
            "child_workflow_instance_id": "id", "child_workflow_run_id": "run",
            "child_workflow_type": "child"});
        let scheduled = history_event("ChildWorkflowScheduled", scheduled);
        let commands = run(case, false, vec![scheduled]).unwrap();
        assert!(commands.is_empty(), "{case}: {commands:?}");
    }
}

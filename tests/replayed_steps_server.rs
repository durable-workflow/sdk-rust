//! Every replay takes the same way as the first run, and reads the same time.

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{json, CancelOptions, Client, Error, Uuid, Value, WorkflowResultOptions};
use futures_util::future::try_join_all;
use std::time::{Duration, Instant};

mod replayed_steps;
use replayed_steps::{worker, LEFT, STEP_AGAIN, TIME, TWO_SCOPES};

async fn runs_return(workflow: &str, inputs: Vec<Vec<&str>>, expected: Value) {
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").ok())
        .build()
        .unwrap();
    let queue = format!("replayed-steps-{}", Uuid::new_v4());
    let checks = async {
        let mut runs = Vec::new();
        for mut input in inputs {
            let name = input.join(" before ");
            input.push(&queue);
            let id = format!("{}-{}", name.replace(' ', "-"), Uuid::new_v4());
            let run = client.start_workflow(workflow, &queue, &id, json!(input));
            runs.push((name, run.await.unwrap()));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        let asked = |name: &str| {
            let outside = [
                "two children",
                "left member",
                "cancelled with a dropped scope",
            ];
            name == "update"
                || workflow == TWO_SCOPES
                || outside.iter().any(|kind| name.starts_with(kind))
        };
        for (_, run) in runs
            .iter()
            .filter(|(name, _)| name == "update before signal")
        {
            run.update("note", json!([]), None).await.unwrap();
            run.signal("go", json!([])).await.unwrap();
        }
        // The requests have to arrive before the steps end.
        let stopping = runs.iter().filter(|(name, _)| name.starts_with("stopping"));
        try_join_all(stopping.map(|(_, run)| run.cancel(CancelOptions::new())))
            .await
            .unwrap();
        let asks = runs.iter().filter(|(name, _)| asked(name));
        try_join_all(asks.map(|(_, run)| run.update("ask", json!([]), None)))
            .await
            .unwrap();
        let mut wrong = Vec::new();
        let end = Instant::now() + Duration::from_secs(40);
        for (name, run) in &runs {
            let left = end.saturating_duration_since(Instant::now());
            let options = WorkflowResultOptions::new().timeout(left.max(Duration::from_secs(1)));
            let result: Result<Value, _> = run.result(options).await;
            let ended = match &result {
                Ok(result) => *result == expected && !name.starts_with("stopping"),
                Err(error) => {
                    name.starts_with("stopping") && matches!(error, Error::WorkflowCancelled(_))
                }
            };
            if !ended {
                wrong.push(format!("{name}: {:.400}", format!("{result:?}")));
                continue;
            }
            let run_id = run.run_id.as_ref().unwrap();
            let export = client.export_workflow_history(&run.workflow_id, run_id);
            let export = export.await.unwrap();
            if name.starts_with("cancelled with a dropped scope") {
                let events = export["history_events"].as_array().unwrap();
                let last = |kind| events.iter().rposition(|event| event["type"] == kind);
                let delivered = last("CancellationScopeDelivered");
                assert!(delivered < last("TimerFired"), "{name}: the step went on");
            }
            let history = WorkflowHistory::from_export(export).unwrap();
            let offline = worker(Client::new("http://127.0.0.1:9").unwrap(), &queue);
            let replay = WorkflowEnvironment::from_worker(offline).replay(&history);
            assert!(replay.unwrap().completed, "{name}");
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    };
    worker(client.clone(), &queue)
        .run_until(checks)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_step_in_a_cancelled_scope_isnt_the_timer_of_its_cleanup() {
    let steps = [
        "activity",
        "timer",
        "child",
        "condition",
        "signal",
        "group",
        "race",
        "scope",
        "lost condition",
    ];
    let cleanups = ["timer", "group", "race"];
    let inputs = steps.map(|step| cleanups.map(|cleanup| vec![step, cleanup]));
    runs_return(STEP_AGAIN, inputs.concat(), json!(true)).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn every_replay_reads_the_time_of_the_first_run() {
    let steps = [
        "retry",
        "heartbeat",
        "update",
        "cancelled loser",
        "deadline",
        "activity",
        "child",
        "timer",
        "condition",
        "group",
        "second failure",
        "left group",
        "left race",
        "left propagating group",
        "left cancelled group",
    ];
    runs_return(TIME, steps.map(|step| vec![step]).to_vec(), json!([])).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_cleanup_in_two_cancelled_scopes_leaves_both() {
    let cleanups = ["timer", "activity", "group", "race", "race won late"];
    let inputs = ["step", "steps"].map(|step| cleanups.map(|cleanup| vec![step, cleanup]));
    runs_return(TWO_SCOPES, inputs.concat(), json!(true)).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn a_run_goes_on_after_a_scope_that_left_a_step_behind() {
    let steps = [
        "activity",
        "abandoned activity",
        "timer",
        "condition",
        "child",
        "abandoned child",
        "group",
    ];
    let awaited = steps.map(|step| ["at once", "later"].map(|when| vec![step, when]));
    let losers = ["timer", "activity", "condition"].map(|next| vec!["loser", next]);
    let scopes = ["activity", "timer", "child"].map(|step| vec!["scope", step]);
    let others = [
        vec!["race", "another race"],
        vec!["two children", "awaiting one"],
        vec!["failed group", "its scope"],
        vec!["left member", "its scope"],
        vec!["left member", "a scope around it"],
        vec!["ended group", "its scope"],
        vec!["ends first", "activity"],
        vec!["ends first", "child"],
        vec!["cleanup", "race"],
        vec!["update", "signal"],
        vec!["kept timer", "started"],
        vec!["kept timer", "of a race"],
        vec!["kept timer", "beside a step"],
        vec!["cleanup", "group"],
        vec!["cleanup", "race that begins with a timer"],
        vec!["stopping child", "the run"],
        vec!["stopping after a shielded scope", "activity"],
        vec!["stopping after a shielded scope", "child"],
        vec!["stopping after a shielded scope", "timer"],
        vec!["stopping after a shielded scope", "loser"],
        vec!["cancelled around a shielded scope", "activity"],
        vec!["cancelled around a shielded scope", "child"],
        vec!["cancelled around a shielded scope", "timer"],
        vec!["cancelled around a shielded scope", "loser"],
        vec!["stopping after a dropped scope", "a step"],
        vec!["cancelled with a dropped scope", "a step"],
        vec!["asks before it awaits", "a step"],
        vec!["records after a start", "a step"],
        vec!["stopping after a start", "open activity"],
        vec!["stopping after a start", "open timer"],
        vec!["stopping after a start", "open child"],
        vec!["stopping after a start", "ended activity"],
        vec!["stopping after a start", "failed activity"],
        vec!["stopping after a start", "ended timer"],
        vec!["stopping after a start", "ended child"],
        vec!["stopping after a start", "ended before the request"],
        vec!["stopping loser", "in a shield"],
        vec!["stopping loser", "in a shielded scope"],
        vec!["loser in a cleanup", "timer"],
        vec!["loser in a cleanup", "child"],
    ];
    let inputs = [&awaited.concat()[..], &losers, &scopes, &others].concat();
    runs_return(LEFT, inputs, json!(true)).await;
}

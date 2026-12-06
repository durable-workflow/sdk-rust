//! Installed/export acceptance against an isolated published Server.
use durable_workflow::{
    json,
    testing::{HistoryExportRevision, WorkflowEnvironment, WorkflowHistory},
    ActivityFailureKind, ActivityOptions, ActivityRetryPolicy, ChildWorkflowFailureKind,
    ChildWorkflowOptions, Client, Error, ParallelOperation, UpdateRejection, Worker,
    WorkflowCommandOptions, WorkflowResultOptions,
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires isolated Native Server with workflow turn enrollment enabled"]
async fn native_worker_records_frozen_patches_and_replays_them_after_a_timer() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1"),
    );
    let endpoint = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&endpoint)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!("rust-staged-replay-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(&queue)
        .poll_timeout(Duration::from_millis(10))
        .supported_patch_ids(&["pricing", "discount"])
        .unwrap();
    worker.register_replayed_workflow(
        "staged-replay",
        || false,
        |ctx, _, state| async move {
            let pricing = ctx.patched("pricing")?;
            let discount = ctx.patched("discount")?;
            state.update(|value| *value = pricing)?;
            ctx.sleep(Duration::from_secs(5)).await?;
            let replayed_pricing = ctx.patched("pricing")?;
            let replayed_discount = ctx.patched("discount")?;
            Ok(json!([
                pricing,
                discount,
                replayed_pricing,
                replayed_discount
            ]))
        },
    );
    worker.register_replayed_query(
        "staged-replay",
        "pricing",
        |_, state: std::sync::Arc<bool>, _| async move { Ok(json!(*state)) },
    );
    worker.register_update("staged-replay", "review", |_, _| async {
        panic!("a rejected update must not reach its handler")
    });
    worker.register_replayed_update_validator(
        "staged-replay",
        "review",
        |_, pricing: std::sync::Arc<bool>, _| {
            assert!(*pricing);
            Err(UpdateRejection::new(
                "pricing change has already been activated",
            ))
        },
    );
    let registration = worker.register().await.unwrap();
    assert_eq!(registration.protocol_version.as_deref(), Some("1.24"));

    let control = reqwest::Client::new();
    let stage = format!("{endpoint}/api/task-queues/{queue}/staged-workflow-patches");
    for (path, change_id) in [
        (stage.clone(), "pricing"),
        (stage.clone(), "discount"),
        (format!("{stage}/activate"), "pricing"),
    ] {
        let response = control
            .post(path)
            .bearer_auth(&token)
            .header("X-Namespace", "default")
            .header("X-Durable-Workflow-Control-Plane-Version", "2")
            .json(&json!({"change_id": change_id}))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "operator request for {change_id} returned {}",
            response.status()
        );
    }

    let handle = client
        .start_workflow("staged-replay", &queue, &queue, json!([]))
        .await
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);
    let querying = handle.clone();
    let query = tokio::spawn(async move { querying.query("pricing", json!([])).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !query.is_finished() {
            worker.run_once().await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(query.await.unwrap().unwrap(), json!(true));
    let updating = handle.clone();
    let update = tokio::spawn(async move { updating.update("review", json!([]), None).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !update.is_finished() {
            worker.run_once().await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let rejection = update
        .await
        .unwrap()
        .unwrap_err()
        .update_validator_rejection()
        .unwrap();
    assert_eq!(
        rejection.message,
        "pricing change has already been activated"
    );
    let watcher = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(45),
        worker.run_until(async move {
            while !watcher.describe().await.unwrap().is_terminal() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!([true, false, true, false]),
    );
    let bundle = client
        .export_workflow_history_with_revision(
            &handle.workflow_id,
            handle.run_id.as_deref().unwrap(),
            HistoryExportRevision::WorkflowTurns,
        )
        .await
        .unwrap();
    let decisions: Vec<_> = bundle["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == "VersionMarkerRecorded")
        .map(|event| {
            (
                &event["payload"]["change_id"],
                &event["payload"]["version"],
                &event["payload"]["staged_workflow_patch"],
            )
        })
        .collect();
    assert_eq!(
        decisions,
        [
            (&json!("pricing"), &json!(1), &json!(true)),
            (&json!("discount"), &json!(-1), &json!(true)),
        ]
    );
    let history = WorkflowHistory::from_tracked_export(bundle, &["pricing", "discount"]).unwrap();
    assert!(
        WorkflowEnvironment::from_worker(worker)
            .replay(&history)
            .unwrap()
            .completed
    );
}

#[tokio::test]
#[ignore = "requires isolated Native Server with workflow turn enrollment enabled"]
async fn native_cooperative_scope_keeps_the_staged_marker_in_the_same_turn() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1"),
    );
    let endpoint = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&endpoint)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!("rust-scope-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(&queue)
        .poll_timeout(Duration::from_millis(10))
        .cooperative_cancellation(true)
        .candidate_cancellation_scope_authoring(true)
        .supported_patch_ids(&["pricing"])
        .unwrap();
    worker.register_workflow("staged-scope", |ctx, _| async move {
        let pricing = ctx.patched("pricing")?;
        ctx.cancellation_scope(false, |_| async move { Ok(json!(pricing)) })
            .await
    });
    let registration = worker.register().await.unwrap();
    assert_eq!(registration.protocol_version.as_deref(), Some("1.24"));
    activate_pricing_patch(&endpoint, &token, &queue).await;

    let handle = client
        .start_workflow("staged-scope", &queue, &queue, json!([]))
        .await
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert!(handle.describe().await.unwrap().is_terminal());
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!(true)
    );
    let export = client
        .export_workflow_history_with_revision(
            &handle.workflow_id,
            handle.run_id.as_deref().unwrap(),
            HistoryExportRevision::WorkflowTurns,
        )
        .await
        .unwrap();
    let events = export["history_events"].as_array().unwrap();
    let markers: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "VersionMarkerRecorded")
        .collect();
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0]["payload"]["staged_workflow_patch"], true);
    let scope = events
        .iter()
        .find(|event| event["type"] == "CancellationScopeOpened")
        .unwrap();
    assert_eq!(scope["payload"]["sequence"], 2);
    assert_eq!(export["workflow_task_turns"].as_array().unwrap().len(), 1);
    let history = WorkflowHistory::from_tracked_export(export, &["pricing"]).unwrap();
    assert!(
        WorkflowEnvironment::from_worker(worker)
            .replay(&history)
            .unwrap()
            .completed
    );
}

async fn activate_pricing_patch(endpoint: &str, token: &str, queue: &str) {
    let control = reqwest::Client::new();
    for suffix in ["", "/activate"] {
        let response = control
            .post(format!(
                "{endpoint}/api/task-queues/{queue}/staged-workflow-patches{suffix}"
            ))
            .bearer_auth(token)
            .header("X-Namespace", "default")
            .header("X-Durable-Workflow-Control-Plane-Version", "2")
            .json(&json!({"change_id":"pricing"}))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "patch setup returned {}",
            response.status()
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated Native Server with workflow turn enrollment enabled"]
async fn native_timer_group_consumes_the_producers_applying_input() {
    verify_native_parallel_timer_application(false).await;
}

#[tokio::test]
#[ignore = "requires isolated Native Server with workflow turn enrollment enabled"]
async fn native_timer_selection_consumes_the_producers_applying_input() {
    verify_native_parallel_timer_application(true).await;
}

async fn verify_native_parallel_timer_application(selection: bool) {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1"),
    );
    let endpoint = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&endpoint)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!("rust-staged-group-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(&queue)
        .poll_timeout(Duration::from_millis(10))
        .supported_patch_ids(&["pricing"])
        .unwrap();
    worker.register_workflow("staged-group", move |ctx, _| async move {
        if selection {
            let outcome = ctx
                .select(vec![
                    ParallelOperation::activity("unpolled", json!([])),
                    ParallelOperation::timer(Duration::from_secs(1)),
                ])
                .await?;
            assert_eq!(outcome.index, 1);
        } else {
            ctx.parallel(vec![
                ParallelOperation::timer(Duration::from_secs(1)),
                ParallelOperation::timer(Duration::from_secs(2)),
            ])
            .await?;
        }
        Ok(json!(ctx.patched("pricing")?))
    });
    assert_eq!(
        worker.register().await.unwrap().protocol_version.as_deref(),
        Some("1.24")
    );
    activate_pricing_patch(&endpoint, &token, &queue).await;

    let run = client
        .start_workflow("staged-group", &queue, &queue, json!([]))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while !run.describe().await.unwrap().is_terminal() {
            worker.run_once().await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        run.result(WorkflowResultOptions::default()).await.unwrap(),
        json!(true)
    );

    let export = client
        .export_workflow_history_with_revision(
            &run.workflow_id,
            run.run_id.as_deref().unwrap(),
            HistoryExportRevision::WorkflowTurns,
        )
        .await
        .unwrap();
    let events = export["history_events"].as_array().unwrap();
    let timers: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "TimerFired")
        .collect();
    assert_eq!(timers.len(), if selection { 1 } else { 2 });
    assert_eq!(export["workflow_task_turns"].as_array().unwrap().len(), 2);
    assert_eq!(
        export["workflow_task_turn_inputs"],
        json!([
        {"history_sequence":timers.last().unwrap()["sequence"], "turn_sequence":2},
        ])
    );
    let markers: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "VersionMarkerRecorded")
        .collect();
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0]["payload"]["version"], 1);
    let history = WorkflowHistory::from_tracked_export(export, &["pricing"]).unwrap();
    assert!(
        WorkflowEnvironment::from_worker(worker)
            .replay(&history)
            .unwrap()
            .completed
    );
}

#[tokio::test]
#[ignore = "requires isolated Native Server with grouped workflow turn inputs enabled"]
async fn native_worker_replays_both_coalesced_activity_group_inputs() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let endpoint = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&endpoint)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!(
        "rust-staged-activity-groups-{}",
        durable_workflow::Uuid::new_v4()
    );
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(&queue)
        .poll_timeout(Duration::from_millis(10))
        .supported_patch_ids(&["pricing"])
        .unwrap();
    worker.register_workflow("staged-activity-groups", |ctx, _| async move {
        let first = ctx.parallel(vec![
            ParallelOperation::activity("echo", json!([1])),
            ParallelOperation::activity("echo", json!([2])),
        ]);
        let second = ctx.parallel(vec![
            ParallelOperation::activity("echo", json!([3])),
            ParallelOperation::activity("echo", json!([4])),
        ]);
        tokio::try_join!(biased; first, second)?;
        Ok(json!(ctx.patched("pricing")?))
    });
    assert_eq!(
        worker.register().await.unwrap().protocol_version.as_deref(),
        Some("1.24")
    );
    activate_pricing_patch(&endpoint, &token, &queue).await;
    let activity_worker = format!("{queue}-activity");
    client
        .register_worker(&activity_worker, &queue, vec![], vec!["echo".into()], 1, 1)
        .await
        .unwrap();
    let run = client
        .start_workflow("staged-activity-groups", &queue, &queue, json!([]))
        .await
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);

    // Finish both groups before the workflow worker polls the successor.
    for _ in 0..4 {
        let task = client
            .poll_activity_task(&activity_worker, &queue, Duration::from_secs(2))
            .await
            .unwrap()
            .expect("all four activities were scheduled");
        client
            .complete_activity_task(
                &task.task_id,
                task.activity_attempt_id.as_deref().unwrap(),
                task.lease_owner.as_deref().unwrap(),
                1,
                &task.payload_codec,
            )
            .await
            .unwrap();
    }
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert!(run.describe().await.unwrap().is_terminal());
    assert_eq!(
        run.result(WorkflowResultOptions::default()).await.unwrap(),
        json!(true)
    );

    let export = client
        .export_workflow_history_with_revision(
            &run.workflow_id,
            run.run_id.as_deref().unwrap(),
            HistoryExportRevision::WorkflowTurns,
        )
        .await
        .unwrap();
    let events = export["history_events"].as_array().unwrap();
    let mut group_closures = std::collections::BTreeMap::new();
    for event in events
        .iter()
        .filter(|event| event["type"] == "ActivityCompleted")
    {
        group_closures.insert(
            event["payload"]["parallel_group_id"].as_str().unwrap(),
            event["sequence"].as_u64().unwrap(),
        );
    }
    let mut closures: Vec<_> = group_closures.into_values().collect();
    closures.sort_unstable();
    assert_eq!(closures.len(), 2);
    assert_eq!(export["workflow_task_turns"].as_array().unwrap().len(), 2);
    assert_eq!(
        export["workflow_task_turn_inputs"],
        json!(closures
            .into_iter()
            .map(|sequence| { json!({"history_sequence": sequence, "turn_sequence": 2}) })
            .collect::<Vec<_>>())
    );
    assert!(events
        .iter()
        .any(|event| event["type"] == "VersionMarkerRecorded"
            && event["payload"]["change_id"] == "pricing"
            && event["payload"]["version"] == 1
            && event["payload"]["staged_workflow_patch"] == true));
    let history = WorkflowHistory::from_tracked_export(export, &["pricing"]).unwrap();
    assert!(
        WorkflowEnvironment::from_worker(worker)
            .replay(&history)
            .unwrap()
            .completed
    );
}

#[tokio::test]
#[ignore = "requires isolated Native Server with terminal child cancellations in grouped workflow turn inputs"]
async fn native_worker_replays_a_child_cancellation_coalesced_with_an_activity_group() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1"),
    );
    let endpoint = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&endpoint)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!(
        "rust-staged-child-cancellation-{}",
        durable_workflow::Uuid::new_v4()
    );
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(&queue)
        .poll_timeout(Duration::from_millis(10))
        .supported_patch_ids(&["pricing"])
        .unwrap();
    worker.register_workflow("staged-child-cancellation", |ctx, _| async move {
        let activities = ctx.parallel(vec![
            ParallelOperation::activity("echo", json!([1])),
            ParallelOperation::activity("echo", json!([2])),
        ]);
        let children = ctx.parallel(vec![
            ParallelOperation::child_workflow(
                "later-child",
                ChildWorkflowOptions::new("separate-child-workers"),
                json!([]),
            ),
            ParallelOperation::child_workflow(
                "first-child",
                ChildWorkflowOptions::new("separate-child-workers"),
                json!([]),
            ),
        ]);
        let (activities, children) = tokio::join!(biased; activities, children);
        activities?;
        let Err(Error::ParallelFailed(failure)) = children else {
            panic!("the child group should settle with its recorded cancellation");
        };
        assert_eq!(failure.member_path, [1]);
        let Error::ChildWorkflowFailed(child) = *failure.cause else {
            panic!("the group should retain the typed child failure");
        };
        assert_eq!(child.kind, ChildWorkflowFailureKind::Cancelled);
        Ok(json!(ctx.patched("pricing")?))
    });
    assert_eq!(
        worker.register().await.unwrap().protocol_version.as_deref(),
        Some("1.24")
    );
    activate_pricing_patch(&endpoint, &token, &queue).await;
    let activity_worker = format!("{queue}-activity");
    client
        .register_worker(&activity_worker, &queue, vec![], vec!["echo".into()], 1, 1)
        .await
        .unwrap();
    let run = client
        .start_workflow("staged-child-cancellation", &queue, &queue, json!([]))
        .await
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);
    for _ in 0..2 {
        let task = client
            .poll_activity_task(&activity_worker, &queue, Duration::from_secs(2))
            .await
            .unwrap()
            .expect("both activities were scheduled");
        client
            .complete_activity_task(
                &task.task_id,
                task.activity_attempt_id.as_deref().unwrap(),
                task.lease_owner.as_deref().unwrap(),
                1,
                &task.payload_codec,
            )
            .await
            .unwrap();
    }

    let run_id = run.run_id.as_deref().unwrap();
    let export = || {
        client.export_workflow_history_with_revision(
            &run.workflow_id,
            run_id,
            HistoryExportRevision::WorkflowTurns,
        )
    };
    let started = export().await.unwrap();
    for name in ["first-child", "later-child"] {
        let child = &started["history_events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| {
                event["type"] == "ChildWorkflowScheduled"
                    && event["payload"]["child_workflow_type"] == name
            })
            .unwrap()["payload"];
        client
            .cancel_workflow(
                child["child_workflow_instance_id"].as_str().unwrap(),
                WorkflowCommandOptions::default(),
            )
            .await
            .unwrap();
    }
    assert_eq!(worker.run_once().await.unwrap(), 1);
    assert!(run.describe().await.unwrap().is_terminal());
    assert_eq!(
        run.result(WorkflowResultOptions::default()).await.unwrap(),
        json!(true)
    );

    let completed = export().await.unwrap();
    let events = completed["history_events"].as_array().unwrap();
    let activity = events
        .iter()
        .rfind(|event| event["type"] == "ActivityCompleted")
        .unwrap();
    let child = events
        .iter()
        .find(|event| event["type"] == "ChildRunCancelled")
        .unwrap();
    assert_eq!(child["payload"]["child_workflow_type"], "first-child");
    assert_eq!(
        completed["workflow_task_turn_inputs"],
        json!([
            {"history_sequence": activity["sequence"], "turn_sequence": 2},
            {"history_sequence": child["sequence"], "turn_sequence": 2}
        ])
    );
    let history = WorkflowHistory::from_tracked_export(completed, &["pricing"]).unwrap();
    assert!(
        WorkflowEnvironment::from_worker(worker)
            .replay(&history)
            .unwrap()
            .completed
    );
}

#[tokio::test]
#[ignore = "requires isolated Native Server with fail-fast grouped workflow turn inputs enabled"]
async fn native_worker_replays_the_recorded_activity_group_failure() {
    replay_terminal_activity_group(false).await;
}

#[tokio::test]
#[ignore = "requires isolated Native Server with terminal timeouts in grouped workflow turn inputs"]
async fn native_worker_replays_the_recorded_activity_group_timeout() {
    replay_terminal_activity_group(true).await;
}

async fn replay_terminal_activity_group(times_out: bool) {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let endpoint = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = Client::builder(&endpoint)
        .token(Some(token.clone()))
        .build()
        .unwrap();
    let queue = format!(
        "rust-staged-group-failure-{}",
        durable_workflow::Uuid::new_v4()
    );
    let mut worker = Worker::new(client.clone(), &queue)
        .worker_id(&queue)
        .poll_timeout(Duration::from_millis(10))
        .supported_patch_ids(&["pricing"])
        .unwrap();
    worker.register_workflow("staged-group-failure", move |ctx, _| async move {
        let mut options = ActivityOptions::new();
        if times_out {
            options = options
                .start_to_close_timeout(Duration::from_secs(2))
                .retry_policy(ActivityRetryPolicy::new(1));
        }
        let result = ctx
            .parallel(vec![
                ParallelOperation::activity("succeed", json!([])),
                ParallelOperation::activity_with_options("fail", options, json!([])),
            ])
            .await;
        let Err(Error::ParallelFailed(failure)) = result else {
            panic!("the terminal activity should fail the group");
        };
        let Error::ActivityFailed(cause) = *failure.cause else {
            panic!("the parallel failure should keep the typed activity cause");
        };
        let outcome = if times_out {
            assert_eq!(cause.kind, ActivityFailureKind::TimedOut);
            cause
                .timeout_kind
                .expect("a timeout should record its kind")
        } else {
            assert_eq!(cause.kind, ActivityFailureKind::Failed);
            cause.message
        };
        let completed: Vec<_> = failure
            .completed
            .into_iter()
            .map(|entry| entry.member_path)
            .collect();
        Ok(json!({
            "member": failure.member_path,
            "completed": completed,
            "outcome": outcome,
            "active": ctx.patched("pricing")?,
        }))
    });
    assert_eq!(
        worker.register().await.unwrap().protocol_version.as_deref(),
        Some("1.24")
    );
    activate_pricing_patch(&endpoint, &token, &queue).await;
    let activity_worker = format!("{queue}-activity");
    client
        .register_worker(
            &activity_worker,
            &queue,
            vec![],
            vec!["succeed".into(), "fail".into()],
            1,
            2,
        )
        .await
        .unwrap();
    let run = client
        .start_workflow("staged-group-failure", &queue, &queue, json!([]))
        .await
        .unwrap();
    assert_eq!(worker.run_once().await.unwrap(), 1);

    let mut tasks = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let task = client
            .poll_activity_task(&activity_worker, &queue, Duration::from_secs(2))
            .await
            .unwrap()
            .expect("both activities were scheduled");
        tasks.insert(task.activity_type.clone(), task);
    }
    let sibling = &tasks["succeed"];
    client
        .complete_activity_task(
            &sibling.task_id,
            sibling.activity_attempt_id.as_deref().unwrap(),
            sibling.lease_owner.as_deref().unwrap(),
            1,
            &sibling.payload_codec,
        )
        .await
        .unwrap();
    let (event_type, expected_outcome) = if times_out {
        // Leave the second activity running until its own deadline closes it.
        tokio::time::timeout(Duration::from_secs(20), async {
            while worker.run_once().await.unwrap() == 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the terminal timeout should wake the workflow");
        ("ActivityTimedOut", "start_to_close")
    } else {
        let failed = &tasks["fail"];
        client
            .fail_activity_task(
                &failed.task_id,
                failed.activity_attempt_id.as_deref().unwrap(),
                failed.lease_owner.as_deref().unwrap(),
                "terminal group member",
                true,
            )
            .await
            .unwrap();
        assert_eq!(worker.run_once().await.unwrap(), 1);
        ("ActivityFailed", "terminal group member")
    };
    assert!(run.describe().await.unwrap().is_terminal());
    assert_eq!(
        run.result(WorkflowResultOptions::default()).await.unwrap(),
        json!({"member":[1],"completed":[[0]],"outcome":expected_outcome,"active":true})
    );

    let export = client
        .export_workflow_history_with_revision(
            &run.workflow_id,
            run.run_id.as_deref().unwrap(),
            HistoryExportRevision::WorkflowTurns,
        )
        .await
        .unwrap();
    let failures: Vec<_> = export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == event_type)
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(export["workflow_task_turns"].as_array().unwrap().len(), 2);
    assert_eq!(
        export["workflow_task_turn_inputs"],
        json!([{"history_sequence": failures[0]["sequence"], "turn_sequence": 2}])
    );
    let history = WorkflowHistory::from_tracked_export(export, &["pricing"]).unwrap();
    let replay = WorkflowEnvironment::from_worker(worker)
        .replay(&history)
        .unwrap();
    assert!(replay.completed);
}

#[tokio::test]
#[ignore = "requires isolated published Server"]
async fn published_server_history_export_replays_offline_and_detects_changed_activity() {
    assert_eq!(
        std::env::var("DURABLE_WORKFLOW_LOCAL_ISOLATED").as_deref(),
        Ok("1")
    );
    let client = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()))
        .build()
        .unwrap();
    let queue = format!("rust-offline-replay-{}", durable_workflow::Uuid::new_v4());
    let mut worker = Worker::new(client.clone(), &queue).poll_timeout(Duration::from_millis(10));
    worker.register_activity("first", |_, args| async move { Ok(args[0].clone()) });
    worker.register_activity("second", |_, args| async move { Ok(args[0].clone()) });
    worker.register_workflow("offline-replay", |ctx, args| async move {
        let number: i32 = ctx.side_effect(|| 42)?;
        let version = ctx.get_version("offline-v1", 1, 1)?;
        let first = ctx.activity("first", args).await?;
        ctx.sleep(Duration::from_secs(1)).await?;
        let second = ctx.activity("second", json!([first])).await?;
        Ok(json!({"number":number,"version":version,"result":second}))
    });
    worker.register().await.unwrap();
    let input = "x".repeat(128 * 1024);
    let handle = client
        .start_workflow("offline-replay", &queue, &queue, json!([input]))
        .await
        .unwrap();
    let watcher = handle.clone();
    tokio::time::timeout(
        Duration::from_secs(45),
        worker.run_until(async move {
            loop {
                if watcher.describe().await.unwrap().is_terminal() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap(),
        json!({"number":42,"version":1,"result":input})
    );
    let export = client
        .export_workflow_history(&handle.workflow_id, handle.run_id.as_deref().unwrap())
        .await
        .unwrap();
    assert_eq!(export["schema"], "durable-workflow.v2.history-export");
    let history = WorkflowHistory::from_export(export).unwrap();
    let env = WorkflowEnvironment::from_worker(worker);
    assert!(env.replay(&history).unwrap().completed);
    let mut changed = WorkflowEnvironment::new().unwrap();
    changed.register_workflow("offline-replay", |ctx, args| async move {
        let _: i32 = ctx.side_effect(|| panic!("recorded side effect must be replayed"))?;
        ctx.get_version("offline-v1", 1, 1)?;
        ctx.activity("changed", args).await
    });
    assert!(
        matches!(changed.replay(&history),Err(Error::NonDeterministicReplay(f)) if f.sequence==Some(3) && f.expected.as_deref()==Some("activity:first") && f.actual.as_deref()==Some("activity:changed"))
    );
    println!("published Server export:128KiB original input replayed unchanged; changed activity diverged at sequence3");
}

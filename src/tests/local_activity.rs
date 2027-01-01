use super::*;

fn responses(path: &str, body: &str, number: usize) -> Option<(&'static str, String)> {
    if path.ends_with("/worker/register") {
        let request: Value = serde_json::from_str(body).unwrap();
        let mut manifest = request["capability_manifest"].clone();
        if path.starts_with("/bad-registration/") {
            manifest["local_activities"]["supported"] = json!(false);
        }
        return Some(("200 OK", json!({"registered":true,"worker_id":request["worker_id"],"namespace":"default",
            "task_queue":request["task_queue"],"capability_manifest":manifest,"protocol_version":"1.20"}).to_string()));
    }
    if path.ends_with("/cancellation-scopes/checkpoint") {
        return Some(("200 OK", json!({}).to_string()));
    }
    if path.contains("/worker/registrations/") {
        return Some(("200 OK", json!({"worker_id":"local-worker","outcome":"deregistered","recovered_workflow_task_count":0}).to_string()));
    }
    if path.ends_with("/cluster/info") {
        if path.starts_with("/external/") {
            return Some(("200 OK", runtime_uploads::policy().to_string()));
        }
        return Some((
            "200 OK",
            json!({"limits":{"max_payload_bytes":1048576}}).to_string(),
        ));
    }
    if path.ends_with("/external-payloads/v1") {
        return Some((
            "201 Created",
            json!({"schema":"durable-workflow.v2.runtime-external-payload-upload.v1", "transport_version":1,
                "reference": runtime_uploads::reference(body)}).to_string(),
        ));
    }
    if path.contains("/workflow-tasks/") && path.ends_with("/heartbeat") {
        if path.starts_with("/closed/") && number > 1
            || path.starts_with("/closed-late/") && number > 2
        {
            return Some((
                "409 Conflict",
                json!({"reason":"workflow_run_closed"}).to_string(),
            ));
        }
        if path.starts_with("/ambiguous/") && number > 1 {
            return Some(("200 OK", json!({"renewed":true}).to_string()));
        }
        let request: Value = serde_json::from_str(body).unwrap();
        // The lease that `frozen` begins with, so by the worker's clock it's over.
        let over =
            path.starts_with("/frozen/") && number == 1 || path.starts_with("/frozen-again/");
        let expires = if over {
            LEASE_START
        } else {
            "2099-01-01T00:00:00Z"
        };
        // The cancellation arrives while the first local activity runs.
        let cancellation = (path.starts_with("/cancelled/") && number > 1).then(|| {
            json!({"request_id":"request-one", "requested_at":"2098-12-31T23:59:00Z",
                "cleanup_deadline_at":"2099-01-01T00:00:00Z", "history_refresh_page_token":"page"})
        });
        return Some((
            "200 OK",
            json!({"cancellation_request":cancellation, "task_id":"local-task", "lease_owner":request["lease_owner"],
            "workflow_task_attempt":request["workflow_task_attempt"], "renewed":true,
            "reason":null,"task_status":"leased","run_status":"running",
            "lease_expires_at":expires})
            .to_string(),
        ));
    }
    None
}

const LEASE_START: &str = "2098-12-31T23:59:00Z";

pub(super) fn setup(case: &str) -> (MockWorkerServer, Worker, WorkflowTask) {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        request_override: Some(responses),
        ..MockWorkerBehavior::default()
    });
    let client = Client::builder(format!("{}/{case}", server.base_url()))
        .build()
        .unwrap();
    let worker = Worker::new(client, "local-queue").worker_id("local-worker");
    let mut task = workflow_task("local.workflow", Vec::new(), DEFAULT_CODEC);
    task.task_id = "local-task".into();
    task.run_id = Some("local-run".into());
    task.lease_owner = Some("local-worker".into());
    (server, worker, task)
}

pub(super) fn committed_local_history(command: &Value) -> Vec<HistoryEvent> {
    vec![
        history_event(
            "ActivityScheduled",
            json!({"sequence":1,"activity_type":command["activity_type"],
            "execution_mode":"local","local_activity":true}),
        ),
        history_event(
            "ActivityCompleted",
            json!({"sequence":1,"activity_type":command["activity_type"],
            "execution_mode":"local","local_activity":true,"result":command["result"],"payload_codec":"avro"}),
        ),
    ]
}

#[tokio::test]
async fn local_activity_executes_typed_values_once_and_cold_replay_is_read_only() {
    let (server, mut worker, task) = setup("typed");
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    worker.register_workflow_avro_value("local.workflow", |ctx, _| async move {
        ctx.local_activity_avro_value("echo", typed_fidelity_probe())
            .await
    });
    worker.register_activity_avro_value("echo", move |ctx, args| {
        observed.fetch_add(1, Ordering::SeqCst);
        async move {
            let response = ctx.heartbeat(typed_fidelity_probe()).await?;
            assert!(response.heartbeat_recorded);
            Ok(args)
        }
    });
    let decision = worker
        .execute_workflow_with_local_activities(task.clone(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(decision.commands.len(), 2);
    let command = &decision.commands[0];
    assert_eq!(command["type"], "record_local_activity");
    assert_eq!(command["attempts"][0]["outcome"], "completed");
    assert_eq!(
        command["attempts"][0]["heartbeats"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        decode_wire_avro_value(&decision.commands[1]["result"], DEFAULT_CODEC).unwrap(),
        AvroValue::Array(vec![typed_fidelity_probe()])
    );
    assert!(server
        .captured_paths()
        .iter()
        .all(|path| !path.contains("/activity-tasks/")));
    let mut replay = task;
    replay.history_events = committed_local_history(command);
    let replayed = worker.execute_workflow_task(replay).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(replayed, vec![decision.commands[1].clone()]);
}

#[tokio::test]
async fn unacknowledged_local_completion_can_execute_again_but_committed_result_cannot() {
    let (_server, mut worker, task) = setup("redelivery");
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity("work", json!([])).await
    });
    worker.register_activity("work", move |_, _| {
        observed.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!("done")) }
    });
    let first = worker
        .execute_workflow_with_local_activities(task.clone(), None)
        .await
        .unwrap()
        .unwrap();
    let second = worker
        .clone()
        .execute_workflow_with_local_activities(task.clone(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(first.commands[0]["result"], second.commands[0]["result"]);
    let mut replay = task;
    replay.history_events = committed_local_history(&second.commands[0]);
    worker
        .clone()
        .execute_workflow_with_local_activities(replay, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn local_activity_retries_with_ordered_attempt_and_heartbeat_reports() {
    let (_server, mut worker, task) = setup("retry");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity_with_options(
            "flaky",
            LocalActivityOptions::new().retry_policy(
                ActivityRetryPolicy::new(3).backoff_intervals([Duration::ZERO, Duration::ZERO]),
            ),
            json!([]),
        )
        .await
    });
    worker.register_activity("flaky", |ctx, _| async move {
        ctx.heartbeat(json!({"attempt":ctx.attempt_number})).await?;
        if ctx.attempt_number < 3 {
            return Err(Error::WorkerLoop("retry me".into()));
        }
        Ok(json!("recovered"))
    });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    let attempts = decision.commands[0]["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 3);
    let mut identities = BTreeSet::new();
    for (i, report) in attempts.iter().enumerate() {
        assert_eq!(report["attempt_number"], i + 1);
        assert_eq!(report["heartbeats"].as_array().unwrap().len(), 1);
        assert!(identities.insert(report["attempt_id"].as_str().unwrap()));
        if i < 2 {
            assert_eq!(report["retry_reason"], "failure");
            assert_eq!(report["backoff_seconds"], 0);
        } else {
            assert!(report.get("retry_reason").is_none());
        }
    }
    assert_eq!(decision.commands[0]["outcome"], "completed");
}

struct Dropped(Arc<AtomicBool>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn refused_or_ambiguous_lease_stops_local_work_without_application_heartbeats() {
    for case in ["closed", "ambiguous"] {
        let (server, mut worker, task) = setup(case);
        let dropped = Arc::new(AtomicBool::new(false));
        let observed = dropped.clone();
        let context = Arc::new(Mutex::new(None));
        let saved = context.clone();
        worker.register_workflow("local.workflow", |ctx, _| async move {
            ctx.local_activity("wait", json!([])).await
        });
        worker.register_activity("wait", move |ctx, _| {
            *saved.lock().unwrap() = Some(ctx);
            let dropped = Dropped(observed.clone());
            async move {
                let _dropped = dropped;
                std::future::pending::<Result<Value>>().await
            }
        });
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            worker.execute_workflow_with_local_activities(task, None),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.is_none());
        assert!(dropped.load(Ordering::SeqCst));
        let ctx = context.lock().unwrap().clone().unwrap();
        assert!(ctx.heartbeat(json!("late")).await.unwrap().should_stop());
        assert!(server
            .captured_paths()
            .iter()
            .all(|p| !p.ends_with("/complete") && !p.ends_with("/fail")));
    }
}

#[tokio::test]
async fn local_activity_timeout_drops_callback_and_replays_typed_failure() {
    for kind in ["start_to_close", "heartbeat"] {
        let (_server, mut worker, task) = setup(kind);
        worker.register_workflow("local.workflow", move |ctx, _| async move {
            let options = if kind == "start_to_close" { LocalActivityOptions::new().start_to_close_timeout(Duration::from_secs(1)) }
                else { LocalActivityOptions::new().heartbeat_timeout(Duration::from_secs(1)) };
            let result = ctx.local_activity_with_options("wait", options, json!([])).await;
            assert!(matches!(result, Err(Error::ActivityFailed(ref f)) if f.kind == ActivityFailureKind::TimedOut && f.timeout_kind.as_deref() == Some(kind)));
            Ok(json!("handled"))
        });
        let dropped = Arc::new(AtomicBool::new(false));
        let observed = dropped.clone();
        worker.register_activity("wait", move |_, _| {
            let dropped = Dropped(observed.clone());
            async move {
                let _dropped = dropped;
                std::future::pending::<Result<Value>>().await
            }
        });
        let decision = worker
            .execute_workflow_with_local_activities(task, None)
            .await
            .unwrap()
            .unwrap();
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(decision.commands[0]["outcome"], "timed_out");
        assert_eq!(decision.commands[0]["timeout_kind"], kind);
        assert_eq!(decision.commands[0]["attempts"][0]["timeout_kind"], kind);
    }
}

/// The report of a failed activity holds them all.
#[tokio::test]
async fn the_heartbeats_of_a_local_activity_are_bounded_over_all_its_attempts() {
    let (_server, mut worker, task) = setup("many-heartbeats");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let options = LocalActivityOptions::new().retry_policy(ActivityRetryPolicy::new(3));
        ctx.local_activity_with_options("large", options, json!([]))
            .await
    });
    worker.register_activity("large", |ctx, _| async move {
        for _ in 0..10 {
            ctx.heartbeat("h".repeat(700_000)).await?;
        }
        Err(Error::WorkerLoop("again".into()))
    });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    let command = &decision.commands[0];
    assert_eq!(command["exception_type"], "ActivityCodecError");
    assert_eq!(command["non_retryable"], true);
    assert_eq!(command["attempts"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn a_local_activitys_input_and_result_go_to_the_storage_with_the_task() {
    let (server, mut worker, task) = setup("external");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity("large", json!(["a".repeat(128)])).await
    });
    worker.register_activity("large", |ctx, _| async move {
        ctx.heartbeat(json!("h".repeat(128))).await?;
        Ok(json!("r".repeat(128)))
    });
    let mut decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    let completion = worker
        .workflow_completion(&mut decision, ("local-task", "local-worker", 1), None)
        .await
        .unwrap();
    let command = &completion.body["commands"][0];
    for field in [&command["arguments"], &command["result"]] {
        assert_eq!(
            field["external_payload"]["schema"],
            crate::runtime_payloads::SCHEMA
        );
    }
    let heartbeat = &command["attempts"][0]["heartbeats"][0];
    assert!(heartbeat["details"]["blob"].is_string());
    assert_eq!(
        server.request_count("/external/api/external-payloads/v1"),
        2
    );
}

const CHECKPOINT: &str = "/api/worker/workflow-tasks/local-task/cancellation-scopes/checkpoint";

/// The commands of each checkpoint.
pub(super) fn checkpoints(server: &MockWorkerServer, case: &str) -> Vec<Vec<Value>> {
    let sent = server.request_bodies(&format!("/{case}{CHECKPOINT}"));
    let commands = |body: Value| body["commands"].as_array().unwrap().clone();
    sent.into_iter().map(commands).collect()
}

/// Each new try of the failed task would run the code again otherwise.
#[tokio::test]
async fn local_activities_that_ran_are_recorded_before_the_task_fails() {
    for late in ["value", "arguments"] {
        let (server, mut worker, task) = setup("large-value");
        worker.register_workflow("local.workflow", move |ctx, _| async move {
            ctx.local_activity("small", json!([])).await?;
            let large = "a".repeat(1_048_576);
            if late == "value" {
                ctx.side_effect(|| json!(large))?;
            }
            ctx.local_activity("large", json!([large])).await
        });
        worker.register_activity("small", |_, _| async { Ok(json!("done")) });
        worker.register_activity("large", |_, _| async {
            panic!("the size is checked before the code runs")
        });
        let turn = worker.execute_workflow_turn(task, None, None).await;
        if late == "value" {
            // The checkpoint finds out that it is too large.
            let Ok(crate::local_activity::WorkflowTurn::Record(_)) = turn else {
                panic!("the value was not recorded before the activity");
            };
            assert!(checkpoints(&server, "large-value").is_empty());
            continue;
        }
        let error = turn.err().unwrap();
        assert!(matches!(error, Error::UnencodableValue(_)), "{error}");
        assert!(
            error.to_string().contains("the limit is 1048576 bytes"),
            "{error}"
        );
        let sent = checkpoints(&server, "large-value");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].len(), 1);
        assert_eq!(sent[0][0]["activity_type"], "small");
    }
}

#[tokio::test]
async fn a_local_activity_is_recorded_before_a_value_that_is_too_large() {
    let (server, mut worker, task) = setup("large-value");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity("small", json!([])).await?;
        ctx.side_effect(|| json!("x".repeat(1_048_576)))
    });
    worker.register_activity("small", |_, _| async { Ok(json!("done")) });
    let mut decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decision.commands.len(), 3);
    let error = worker
        .workflow_completion(&mut decision, ("local-task", "local-worker", 1), None)
        .await
        .err()
        .unwrap();
    assert!(crate::runtime_uploads::is_too_large(&error), "{error}");
    let sent = checkpoints(&server, "large-value");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].len(), 1);
    assert_eq!(sent[0][0]["type"], "record_local_activity");
}

/// The Server writes at most 5,000 events at once, and a local activity makes
/// three.
#[tokio::test]
async fn many_steps_are_recorded_before_the_next_local_activity() {
    let (_server, mut worker, task) = setup("many");
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    worker.register_workflow("local.workflow", |ctx, _| async move {
        for _ in 0..1_000 {
            ctx.local_activity("small", json!([])).await?;
        }
        Ok(Value::Null)
    });
    worker.register_activity("small", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!("done")) }
    });
    let turn = worker.execute_workflow_turn(task, None, None).await;
    assert!(matches!(
        turn,
        Ok(crate::local_activity::WorkflowTurn::Record(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 334);
}

/// The Server can't record the outcome of a local activity behind a step that it
/// refuses, and then the activity would run again on every try.
#[tokio::test]
async fn no_local_activity_runs_behind_a_step_that_the_server_can_refuse() {
    for (step, refusable) in [
        ("nothing", false),
        ("local activity", false),
        ("side effect", false),
        ("patch", false),
        ("search attribute", true),
        ("memo", true),
        ("stream", true),
        ("new condition", true),
    ] {
        let (_server, mut worker, task) = setup("behind");
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        worker.register_workflow("local.workflow", move |ctx, _| async move {
            match step {
                "local activity" => {
                    ctx.local_activity("small", json!([])).await?;
                }
                "side effect" => {
                    ctx.side_effect(|| 1)?;
                }
                "patch" => {
                    ctx.patched("later")?;
                }
                "search attribute" => {
                    ctx.upsert_search_attributes(SearchAttributeUpdate::new().int("a.b", 1)?)?;
                }
                "memo" => ctx.upsert_memo(json!({"stage": "open"}))?,
                "stream" => {
                    let item = WorkflowStreamAppendItem::new(json!(1))?;
                    ctx.append_workflow_stream("progress", &[item], None)?;
                }
                "new condition" => {
                    let options = ConditionWaitOptions::new("ready", "v1");
                    ctx.wait_condition(options, || Ok(true)).await?;
                }
                _ => {}
            }
            ctx.local_activity("small", json!([])).await
        });
        worker.register_activity("small", move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!("done")) }
        });
        let turn = worker.execute_workflow_turn(task, None, None).await;
        let recorded = matches!(turn, Ok(crate::local_activity::WorkflowTurn::Record(_)));
        let ran = calls.load(Ordering::SeqCst) != 0;
        assert_eq!((recorded, ran), (refusable, !refusable), "{step}");
    }
}

/// The Server takes 1,000 heartbeats for all attempts together.
#[tokio::test]
async fn the_newest_of_too_many_heartbeats_is_kept() {
    let (_server, mut worker, task) = setup("beats");
    let calls = Arc::new(AtomicUsize::new(0));
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let options = LocalActivityOptions::new().retry_policy(ActivityRetryPolicy::new(3));
        ctx.local_activity_with_options("beats", options, json!([]))
            .await
    });
    worker.register_activity("beats", move |ctx, _| {
        let attempt = calls.fetch_add(1, Ordering::SeqCst);
        async move {
            for at in 0..[400, 1_200, 1_200][attempt] {
                ctx.heartbeat(at).await?;
            }
            if attempt < 2 {
                return Err(Error::WorkerLoop("again".into()));
            }
            Ok(json!("done"))
        }
    });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    let attempts = decision.commands[0]["attempts"].as_array().unwrap();
    let beats: Vec<_> = attempts
        .iter()
        .map(|attempt| attempt["heartbeats"].as_array().unwrap())
        .collect();
    assert_eq!(
        beats.iter().map(|beats| beats.len()).collect::<Vec<_>>(),
        [400, 600, 0]
    );
    let last = encode_typed_envelope(
        &crate::unencodable::heartbeat_details(&1_199).unwrap(),
        DEFAULT_CODEC,
    )
    .unwrap();
    assert_eq!(beats[1][599]["details"], last);
}

#[tokio::test]
async fn total_deadline_includes_backoff_and_prevents_another_callback() {
    let (_server, mut worker, task) = setup("total");
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let result = ctx.local_activity_with_options("flaky", LocalActivityOptions::new()
            .schedule_to_close_timeout(Duration::from_secs(1))
            .retry_policy(ActivityRetryPolicy::new(3).backoff_intervals([Duration::from_secs(3), Duration::ZERO])), json!([])).await;
        assert!(matches!(result, Err(Error::ActivityFailed(f)) if f.timeout_kind.as_deref() == Some("schedule_to_close")));
        Ok(Value::Null)
    });
    worker.register_activity("flaky", move |_, _| {
        observed.fetch_add(1, Ordering::SeqCst);
        async { Err(Error::WorkerLoop("fail before backoff".into())) }
    });
    let decision = tokio::time::timeout(
        Duration::from_secs(3),
        worker.execute_workflow_with_local_activities(task, None),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        decision.commands[0]["attempts"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        decision.commands[0]["attempts"][1]["timeout_kind"],
        "schedule_to_close"
    );
}

#[tokio::test]
async fn application_heartbeats_extend_only_the_heartbeat_timeout() {
    let (_server, mut worker, task) = setup("heartbeat-extension");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity_with_options(
            "wait",
            LocalActivityOptions::new()
                .heartbeat_timeout(Duration::from_secs(1))
                .schedule_to_close_timeout(Duration::from_secs(5)),
            json!([]),
        )
        .await
    });
    worker.register_activity("wait", |ctx, _| async move {
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_millis(400)).await;
            ctx.heartbeat(json!("alive")).await?;
        }
        Ok(json!("done"))
    });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decision.commands[0]["outcome"], "completed");
    assert_eq!(
        decision.commands[0]["attempts"][0]["heartbeats"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
}

#[tokio::test]
async fn local_work_retains_the_workflow_future_across_mixed_commands() {
    let (_server, mut worker, task) = setup("mixed");
    let side_effects = Arc::new(AtomicUsize::new(0));
    let observed = side_effects.clone();
    worker.register_workflow("local.workflow", move |ctx, _| {
        let observed = observed.clone();
        async move {
            ctx.side_effect(|| {
                observed.fetch_add(1, Ordering::SeqCst);
                json!("prefix")
            })?;
            ctx.local_activity("one", json!([])).await?;
            ctx.local_activity("two", json!([])).await?;
            ctx.activity("remote", json!([])).await
        }
    });
    worker.register_activity("one", |_, _| async { Ok(json!(1)) });
    worker.register_activity("two", |_, _| async { Ok(json!(2)) });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(side_effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        decision
            .commands
            .iter()
            .map(|c| c["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "record_side_effect",
            "record_local_activity",
            "record_local_activity",
            "schedule_activity"
        ]
    );
}

/// The Server refuses the whole task over a blank message, and the run stood still.
#[tokio::test]
async fn a_local_activity_that_fails_without_a_message_is_reported() {
    let (_server, mut worker, task) = setup("blank-message");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let Err(Error::ActivityFailed(failure)) = ctx.local_activity("fail", json!([])).await
        else {
            panic!("the activity fails");
        };
        assert_eq!(failure.exception_type.as_deref(), Some("shop.out_of_stock"));
        Ok(json!(failure.message))
    });
    worker.register_activity("fail", |_, _| async {
        Err(ActivityError::new("shop.out_of_stock", "  ")
            .non_retryable(true)
            .into())
    });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    let attempts = decision.commands[0]["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        attempts[0]["message"],
        "shop.out_of_stock was returned without a message."
    );
}

/// The Server records the text as it was sent, so a replay sees it like that (#732).
#[tokio::test]
async fn a_workflow_sees_a_local_error_message_as_it_was_sent() {
    for message in [" no stock", "\nno stock", "no stock \n", "\0no stock"] {
        let (_server, mut worker, task) = setup("padded-message");
        worker.register_workflow("local.workflow", move |ctx, _| async move {
            let Err(Error::ActivityFailed(failure)) = ctx.local_activity("fail", json!([])).await
            else {
                panic!("the activity fails");
            };
            assert_eq!(failure.message, message);
            Ok(Value::Null)
        });
        worker.register_activity("fail", move |_, _| async move {
            Err(ActivityError::new("shop.out_of_stock", message)
                .non_retryable(true)
                .into())
        });
        let decision = worker
            .execute_workflow_with_local_activities(task, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decision.commands[0]["message"], message);
        assert_eq!(decision.commands[1]["type"], "complete_workflow");
    }
}

#[tokio::test]
async fn local_non_retryable_type_and_missing_registration_do_not_retry() {
    for registered in [true, false] {
        let (_server, mut worker, task) = setup("non-retryable");
        worker.register_workflow("local.workflow", |ctx, _| async move {
            let result = ctx
                .local_activity_with_options(
                    "fail",
                    LocalActivityOptions::new().retry_policy(
                        ActivityRetryPolicy::new(3).non_retryable_error_type("RustActivityError"),
                    ),
                    json!([]),
                )
                .await;
            assert!(matches!(result, Err(Error::ActivityFailed(f)) if f.non_retryable));
            Ok(Value::Null)
        });
        if registered {
            worker.register_activity("fail", |_, _| async {
                Err(Error::WorkerLoop("permanent".into()))
            });
        }
        let decision = worker
            .execute_workflow_with_local_activities(task, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decision.commands[0]["outcome"], "failed");
        assert_eq!(
            decision.commands[0]["attempts"].as_array().unwrap().len(),
            1
        );
    }
}

#[tokio::test]
async fn state_query_replays_local_result_without_executing_activity() {
    let (server, mut worker, task) = setup("query");
    worker.register_replayed_workflow(
        "local.workflow",
        || None::<Value>,
        |ctx, _, state| async move {
            let result = ctx.local_activity("recorded", json!([])).await?;
            state.update(|current| *current = Some(result))?;
            Ok(Value::Null)
        },
    );
    worker.register_replayed_query::<Option<Value>, _, _>(
        "local.workflow",
        "inspect",
        |_, state, _| async move { Ok(state.as_ref().clone().unwrap()) },
    );
    worker.register_activity("recorded", |_, _| async {
        panic!("queries cannot execute local side effects")
    });
    let command = json!({"activity_type":"recorded", "result":fixture_envelope(json!("durable"))});
    let query: QueryTask = serde_json::from_value(json!({"query_task_id":"query-local", "workflow_type":"local.workflow",
        "query_name":"inspect", "payload_codec":"avro", "workflow_arguments":task.arguments,
        "history_events":committed_local_history(&command).into_iter().map(|e| json!({"event_type":e.event_type,"payload":e.payload})).collect::<Vec<_>>() })).unwrap();
    let result = worker.execute_query_task(query).await.unwrap();
    assert_eq!(result.into_json().unwrap(), json!("durable"));
    assert!(server.captured_paths().is_empty());
}

#[test]
fn local_call_rejects_remote_and_unmarked_history() {
    for marker in [None, Some(json!(false))] {
        let mut event = history_event(
            "ActivityScheduled",
            json!({"sequence":1,"activity_type":"work"}),
        );
        if let Some(marker) = marker {
            event.payload["local_activity"] = marker;
        }
        let ctx = workflow_context(vec![event]);
        let mut call = Box::pin(ctx.local_activity("work", json!([])));
        let mut cx = TaskContext::from_waker(noop_waker_ref());
        assert!(
            matches!(ctx.outcome_or_fault(call.as_mut().poll(&mut cx)), Poll::Ready(Err(Error::NonDeterministicReplay(f)))
            if f.reason == "activity_execution_mode_mismatch")
        );
    }
}

#[tokio::test]
async fn local_registration_belongs_to_one_worker_id() {
    let (server, mut worker, _) = setup("registration");
    worker.register_workflow("local.workflow", |_, _| async move { Ok(Value::Null) });
    worker.register().await.unwrap();
    let request = server.request_body("/registration/api/worker/register");
    assert_eq!(
        request["capability_manifest"]["local_activities"]["supported"],
        true
    );
    assert!(request["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|capability| capability == "local_activities"));
    assert!(worker.registered.load(Ordering::SeqCst));
    let changed = worker.clone().worker_id("another-worker");
    assert!(!changed.registered.load(Ordering::SeqCst));
    assert!(worker.registered.load(Ordering::SeqCst));
}

/// A condition that became true, then local work: one completion carries both.
#[tokio::test]
async fn local_work_follows_a_condition_in_the_same_task() {
    let (_server, mut worker, mut task) = setup("clock");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let reads = ctx.clone();
        ctx.wait_condition(
            ConditionWaitOptions::new("ready", "sha256:ready"),
            move || Ok(!reads.signals("ready")?.is_empty()),
        )
        .await?;
        ctx.local_activity("echo", json!(["after"])).await
    });
    worker.register_activity("echo", |_ctx, args| async move { Ok(args) });
    task.history_events = vec![
        history_event(
            "ConditionWaitOpened",
            json!({"sequence":1,"condition_wait_id":"wait-0","condition_key":"ready",
                "condition_definition_fingerprint":"sha256:ready"}),
        ),
        history_event(
            "SignalReceived",
            json!({"signal_id":"signal-0","signal_name":"ready",
                "arguments":fixture_envelope(json!([]))}),
        ),
        history_event(
            "SignalApplied",
            json!({"signal_id":"signal-0","signal_name":"ready"}),
        ),
    ];
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    let kinds: Vec<_> = decision
        .commands
        .iter()
        .map(|command| &command["type"])
        .collect();
    assert_eq!(
        kinds,
        [
            "resolve_condition_wait",
            "record_local_activity",
            "complete_workflow"
        ]
    );
}

fn heartbeats(server: &MockWorkerServer) -> usize {
    let paths = server.captured_paths();
    paths
        .iter()
        .filter(|path| path.ends_with("/heartbeat"))
        .count()
}

#[tokio::test]
async fn a_running_local_activity_renews_its_claim_once_a_second() {
    let (server, mut worker, task) = setup("slow");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity("slow", json!([])).await
    });
    worker.register_activity("slow", |_, _| async {
        tokio::time::sleep(Duration::from_millis(3300)).await;
        Ok(json!("done"))
    });
    let decision = worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decision.commands[0]["type"], "record_local_activity");
    // One before it starts, one a second, and one before its outcome counts.
    assert_eq!(heartbeats(&server), 5);
}

/// Runs up to `most` local activities that take `each`. Returns what became of the turn, how many
/// commands it has, how often the activity ran, how often the claim was renewed, and the time.
async fn many_local_activities(
    case: &str,
    most: usize,
    each: Duration,
) -> (&'static str, usize, usize, usize, Duration) {
    let (server, mut worker, task) = setup(case);
    let ran = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&ran);
    worker.register_workflow("local.workflow", move |ctx, _| async move {
        for _ in 0..most {
            ctx.local_activity("one", json!([])).await?;
        }
        Ok(json!("done"))
    });
    worker.register_activity("one", move |_, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        async move {
            tokio::time::sleep(each).await;
            Ok(json!("done"))
        }
    });
    let started = Instant::now();
    let turn = worker.execute_workflow_turn(task, None, None).await;
    let (what, commands) = match turn.unwrap() {
        crate::local_activity::WorkflowTurn::Decided(decision) => {
            ("decided", decision.commands.len())
        }
        crate::local_activity::WorkflowTurn::Record(prefix) => ("record", prefix.commands().len()),
        crate::local_activity::WorkflowTurn::ClaimLost => ("lost", 0),
        crate::local_activity::WorkflowTurn::CancellationRequested(_) => ("cancelled", 0),
    };
    let ran = ran.load(Ordering::SeqCst);
    (what, commands, ran, heartbeats(&server), started.elapsed())
}

#[tokio::test]
async fn short_local_activities_share_a_renewal() {
    let (what, commands, ran, renewals, took) =
        many_local_activities("many", 100, Duration::ZERO).await;
    assert_eq!((what, commands, ran), ("decided", 101, 100));
    assert!(renewals <= 1 + took.as_secs() as usize, "{renewals}");
}

/// The renewal during the activity was only a moment ago, but the worker asks again after it.
#[tokio::test]
async fn no_local_activity_starts_on_a_claim_that_a_long_one_lost() {
    let long = Duration::from_millis(1100);
    let (what, _, ran, renewals, _) = many_local_activities("closed-late", 2, long).await;
    assert_eq!((what, ran, renewals), ("lost", 1, 3));
}

/// The cancellation arrives right after the first renewal. What starts before the next one runs
/// once and is recorded.
#[tokio::test]
async fn a_cancellation_reaches_short_local_activities_within_about_a_second() {
    let short = Duration::from_millis(50);
    let (what, commands, ran, _, took) = many_local_activities("cancelled", 1, short).await;
    assert_eq!((what, commands, ran), ("decided", 2, 1));
    assert!(took < Duration::from_secs(1));
    let (what, commands, ran, _, took) = many_local_activities("cancelled", 100, short).await;
    assert_eq!((what, commands), ("record", ran));
    assert!((2..100).contains(&ran), "{ran}");
    assert!(took < Duration::from_secs(3), "{took:?}");
}

#[tokio::test]
async fn a_local_activity_starts_only_while_the_lease_lasts_by_the_workers_clock() {
    // A worker that stood still after the renewal's answer asks once more.
    for (case, renewals, runs) in [("frozen", 2, 1), ("frozen-again", 2, 0)] {
        let (server, mut worker, task) = setup(case);
        worker.client.workflow_lease = workflow_lease::WorkflowLease::read(
            &json!({"server_time": LEASE_START, "task": {"lease_expires_at": LEASE_START}}),
        );
        let ran = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&ran);
        worker.register_workflow("local.workflow", |ctx, _| async move {
            ctx.local_activity("count", json!([])).await
        });
        worker.register_activity("count", move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!("done")) }
        });
        let decision = worker
            .execute_workflow_with_local_activities(task, None)
            .await
            .unwrap();
        assert_eq!(decision.is_some(), runs == 1, "{case}");
        assert_eq!(ran.load(Ordering::SeqCst), runs, "{case}");
        assert_eq!(heartbeats(&server), renewals, "{case}");
    }
}

#[tokio::test]
async fn a_refused_renewal_ends_the_local_activity_and_is_not_repeated() {
    let (server, mut worker, task) = setup("closed");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        ctx.local_activity("slow", json!([])).await
    });
    worker.register_activity("slow", |_, _| async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        Ok(json!("done"))
    });
    let started = Instant::now();
    assert!(worker
        .execute_workflow_with_local_activities(task, None)
        .await
        .unwrap()
        .is_none());
    assert!(started.elapsed() < Duration::from_secs(2));
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(heartbeats(&server), 2);
    let paths = server.captured_paths();
    let ended = |path: &String| path.ends_with("/complete") || path.ends_with("/fail");
    assert!(!paths.iter().any(ended), "{paths:?}");
}

/// What a turn records when the cancellation arrives while `first` runs, and how
/// often each activity ran.
async fn turn_cancelled_during(
    first: &'static str,
    drop_cancelled: bool,
) -> (crate::local_activity::WorkflowTurn, usize, usize) {
    let (_server, worker, task) = setup("cancelled");
    let mut worker = worker.drop_cancelled_activities(drop_cancelled);
    let (firsts, seconds) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    worker.register_workflow("local.workflow", move |ctx, _| async move {
        let options = LocalActivityOptions::new().retry_policy(ActivityRetryPolicy::new(
            if first == "retried" { 3 } else { 1 },
        ));
        let result = ctx
            .local_activity_with_options(first, options, json!([]))
            .await;
        if result.as_ref().is_err_and(|error| error.is_cancellation()) {
            return result;
        }
        ctx.local_activity("second", json!([])).await
    });
    let count = Arc::clone(&firsts);
    worker.register_activity(first, move |ctx, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async move {
            if matches!(first, "heeds" | "ignores") {
                while ctx.heartbeat(json!({})).await.is_ok() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            // The worker asks the Server again after a second.
            if !matches!(first, "heeds" | "ignores" | "sleeps") {
                tokio::time::sleep(Duration::from_millis(1100)).await;
            }
            match first {
                "heeds" => ctx.heartbeat(json!({})).await.map(|_| json!(null)),
                "fails" | "retried" => Err(Error::WorkerLoop("no".into())),
                "sleeps" => std::future::pending().await,
                _ => Ok(json!("done")),
            }
        }
    });
    let count = Arc::clone(&seconds);
    worker.register_activity("second", move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(json!("done")) }
    });
    let turn = worker
        .execute_workflow_turn(task, None, None)
        .await
        .unwrap();
    let ran = |count: &AtomicUsize| count.load(Ordering::SeqCst);
    (turn, ran(&firsts), ran(&seconds))
}

#[tokio::test]
async fn an_outcome_is_kept_when_the_cancellation_arrives_during_a_local_activity() {
    for (first, outcome) in [
        ("ends", "completed"),
        ("fails", "failed"),
        ("ignores", "completed"),
    ] {
        let (turn, ran, second) = turn_cancelled_during(first, false).await;
        let crate::local_activity::WorkflowTurn::Record(prefix) = turn else {
            panic!("{first}: the outcome was dropped");
        };
        let commands = prefix.commands();
        assert_eq!(commands.len(), 1, "{first}");
        assert_eq!(commands[0]["type"], "record_local_activity");
        assert_eq!(commands[0]["outcome"], outcome, "{first}");
        assert_eq!((ran, second), (1, 0), "{first}");
    }
}

#[tokio::test]
async fn a_local_activity_that_stops_for_the_cancellation_records_nothing() {
    for (first, drop_cancelled) in [("heeds", false), ("retried", false), ("sleeps", true)] {
        let (turn, ran, second) = turn_cancelled_during(first, drop_cancelled).await;
        assert!(
            matches!(
                &turn,
                crate::local_activity::WorkflowTurn::CancellationRequested(request)
                    if request.request_id == "request-one"
            ),
            "{first}"
        );
        assert_eq!((ran, second), (1, 0), "{first}");
    }
}

/// An open group is a step like any other. The worker must not leave it out
/// here: without a step to record, it would give the task up.
#[tokio::test]
async fn an_open_group_is_recorded_before_a_local_activity() {
    let (_server, mut worker, task) = setup("group");
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let child = || {
            ParallelOperation::child_workflow("child", ChildWorkflowOptions::new("q"), json!([]))
        };
        let _group = ctx.start(ctx.parallel(vec![child(), child()]));
        ctx.local_activity("never", json!([])).await
    });
    worker.register_activity("never", |_, _| async {
        panic!("the group is recorded before the code runs")
    });
    let turn = worker.execute_workflow_turn(task, None, None).await;
    let Ok(crate::local_activity::WorkflowTurn::Record(prefix)) = turn else {
        panic!("the group was dropped");
    };
    let kinds: Vec<_> = prefix.commands().iter().map(|one| &one["type"]).collect();
    assert_eq!(kinds, ["start_child_workflow", "start_child_workflow"]);
}

#[test]
fn only_a_group_after_the_last_outcome_is_dropped() {
    let member = json!({"type": "start_child_workflow", "parallel_group_path": []});
    let outcome = json!({"type": "record_local_activity"});
    let timer = json!({"type": "start_timer"});
    let mut commands = vec![member.clone(), outcome, timer, member.clone(), member];
    crate::local_activity::drop_refused_group(&mut commands);
    let kinds: Vec<_> = commands.iter().map(|one| &one["type"]).collect();
    assert_eq!(
        kinds,
        [
            "start_child_workflow",
            "record_local_activity",
            "start_timer"
        ]
    );
}

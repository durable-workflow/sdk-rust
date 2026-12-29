use durable_workflow::{
    json,
    testing::{TestingError, WorkflowEnvironment, WorkflowHistory},
    ActivityError, ActivityOptions, ActivityRetryPolicy, Error, LocalActivityOptions,
    ParallelOperation, ParallelResult, SelectionKey,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

fn two_activities(first: &'static str, second: &'static str) -> WorkflowEnvironment {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_workflow("two", move |ctx, _| async move {
        let a = ctx.activity(first, json!([])).await?;
        let b = ctx.activity(second, json!([])).await?;
        Ok(json!([a, b]))
    });
    env.register_activity("alpha", |_, _| async { Ok(json!("a")) });
    env.register_activity("beta", |_, _| async { Ok(json!("b")) });
    env
}

#[tokio::test]
async fn unchanged_api_history_and_cli_export_replay_without_server_or_activity_callbacks() {
    let mut env = two_activities("alpha", "beta");
    assert_eq!(
        env.run_workflow("two", ()).await.unwrap(),
        json!(["a", "b"])
    );
    let history = env.last_history().unwrap();
    let export = history.export();
    let mut replay = two_activities("alpha", "beta");
    replay.mock_activity("alpha", |_, _| async {
        panic!("replay must not execute activities")
    });
    let imported = WorkflowHistory::from_export(export).unwrap();
    assert!(replay.replay(&imported).unwrap().completed);
    let response = json!({"events":history.events(),"next_page_token":null});
    let imported = WorkflowHistory::from_history("two", (), response)
        .unwrap()
        .task_queue("test");
    assert!(replay.replay(&imported).unwrap().completed);
}

#[tokio::test]
async fn reordered_and_changed_activity_types_report_exact_divergence() {
    let mut original = two_activities("alpha", "beta");
    original.run_workflow("two", ()).await.unwrap();
    let history = original.last_history().unwrap();
    for (first, second, sequence, expected, actual) in [
        ("beta", "alpha", 1, "alpha", "beta"),
        ("alpha", "gamma", 2, "beta", "gamma"),
    ] {
        let candidate = two_activities(first, second);
        let Error::NonDeterministicReplay(failure) = candidate.replay(history).unwrap_err() else {
            panic!("divergence must retain its typed failure");
        };
        assert_eq!(failure.sequence, Some(sequence));
        assert_eq!(
            failure.expected.as_deref(),
            Some(format!("activity:{expected}").as_str())
        );
        assert_eq!(
            failure.actual.as_deref(),
            Some(format!("activity:{actual}").as_str())
        );
    }
}

#[tokio::test]
async fn real_and_mocked_activities_retries_timers_and_markers_run_in_process() {
    let mut env = WorkflowEnvironment::new().unwrap();
    let side_effects = Arc::new(AtomicUsize::new(0));
    let effects = side_effects.clone();
    env.register_workflow("retry", move |ctx, _| {
        let effects = effects.clone();
        async move {
            let snapshot = ctx.side_effect(|| effects.fetch_add(1, Ordering::SeqCst))?;
            let version = ctx.get_version("change", 1, 2)?;
            let value = ctx
                .activity_with_options(
                    "flaky",
                    ActivityOptions::new().retry_policy(
                        ActivityRetryPolicy::new(3).backoff_intervals([Duration::from_secs(3600)]),
                    ),
                    json!([version]),
                )
                .await?;
            ctx.sleep(Duration::from_secs(86400)).await?;
            Ok(json!({"snapshot":snapshot,"value":value}))
        }
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    env.register_activity("flaky", move |ctx, input| {
        let count = count.clone();
        async move {
            count.fetch_add(1, Ordering::SeqCst);
            assert!(
                ctx.heartbeat(json!({"attempt":ctx.attempt_number}))
                    .await?
                    .heartbeat_recorded
            );
            if ctx.attempt_number < 3 {
                return Err(ActivityError::new("Transient", "try again").into());
            }
            Ok(input[0].clone())
        }
    });
    let result = tokio::time::timeout(Duration::from_secs(2), env.run_workflow("retry", ()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, json!({"snapshot":0,"value":2}));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(side_effects.load(Ordering::SeqCst), 1);
    assert!(env.replay(env.last_history().unwrap()).unwrap().completed);
    assert_eq!(side_effects.load(Ordering::SeqCst), 1);

    env.mock_activity("flaky", |_, _| async { Ok(json!("mock")) });
    assert_eq!(
        env.run_workflow("retry", ()).await.unwrap()["value"],
        "mock"
    );
}

#[tokio::test]
async fn activity_failures_reach_workflow_as_live_typed_outcomes_in_both_modes() {
    for local in [false, true] {
        let mut env = WorkflowEnvironment::new().unwrap();
        env.register_activity("failure", |_, args| async move {
            Err(ActivityError::new("PaymentDeclined", "card declined")
                .non_retryable(args[0] == 2)
                .into())
        });
        env.register_workflow("failures",move |ctx,_| async move {
            let mut out=Vec::new();
            for case in 0..3 {
                let policy=ActivityRetryPolicy::new(3).non_retryable_error_type(if case==0 {"PaymentDeclined"} else {"Other"});
                let result=if local {
                    ctx.local_activity_with_options("failure",LocalActivityOptions::new().retry_policy(policy),json!([case])).await
                } else {
                    ctx.activity_with_options("failure",ActivityOptions::new().retry_policy(policy),json!([case])).await
                };
                let Err(Error::ActivityFailed(failure))=result else {panic!("expected typed terminal failure local={local} case={case}: {result:?}");};
                out.push(json!({"type":failure.exception_type,"message":failure.message,"attempt":failure.attempt_number,"non_retryable":failure.non_retryable}));
            }
            Ok(json!(out))
        });
        assert_eq!(
            env.run_workflow("failures", ()).await.unwrap(),
            json!([
                {"type":"PaymentDeclined","message":"card declined","attempt":1,"non_retryable":true},
                {"type":"PaymentDeclined","message":"card declined","attempt":3,"non_retryable":false},
                {"type":"PaymentDeclined","message":"card declined","attempt":1,"non_retryable":true},
            ])
        );
        assert!(env.replay(env.last_history().unwrap()).unwrap().completed);
    }
}

#[tokio::test]
async fn direct_activity_and_uncaught_workflow_failures_keep_their_types() {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_activity("fail", |_, _| async {
        Err(ActivityError::new("Declined", "no")
            .non_retryable(true)
            .into())
    });
    assert!(
        matches!(env.run_activity("fail",()).await,Err(Error::ActivityError(e)) if e.exception_type=="Declined")
    );
    env.register_workflow("fail", |ctx, _| async move {
        ctx.activity("fail", json!([])).await
    });
    assert!(
        matches!(env.run_workflow("fail",()).await,Err(Error::ActivityFailed(f)) if f.exception_type.as_deref()==Some("Declined"))
    );
}

#[tokio::test]
async fn recorded_select_reuses_worker_resolution_and_loser_await_paths() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/durable_selection_runtime_history.json"
    ))
    .unwrap();
    let history = WorkflowHistory::from_history("select", (), fixture["history"].clone())
        .unwrap()
        .task_queue("default");
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_workflow("select", |ctx, _| async move {
        let selected = ctx
            .select_keyed(vec![
                (
                    "slow",
                    ParallelOperation::activity_with_options(
                        "slow-activity",
                        ActivityOptions::new().task_queue("default"),
                        json!([]),
                    ),
                ),
                (
                    "fast",
                    ParallelOperation::activity_with_options(
                        "fast-activity",
                        ActivityOptions::new().task_queue("default"),
                        json!([]),
                    ),
                ),
            ])
            .await?;
        assert_eq!(selected.key, SelectionKey::Name("fast".into()));
        assert_eq!(
            selected.value,
            Some(ParallelResult::Activity(json!("winner-value")))
        );
        assert_eq!(
            selected
                .handle(&SelectionKey::Name("slow".into()))
                .unwrap()
                .await_result()
                .await?,
            ParallelResult::Activity(json!("loser-value"))
        );
        Ok(json!("done"))
    });
    assert!(env.replay(&history).unwrap().completed);
}

#[tokio::test]
async fn incomplete_histories_and_new_unrecorded_commands_are_refused() {
    assert!(matches!(
        WorkflowHistory::from_history("test", (), json!({"events":[],"next_page_token":"more"})),
        Err(Error::Testing(TestingError::InvalidHistory(_)))
    ));
    let env = two_activities("alpha", "beta");
    let empty = WorkflowHistory::from_history("two", (), json!([])).unwrap();
    assert!(
        matches!(env.replay(&empty),Err(Error::NonDeterministicReplay(f)) if f.reason=="unrecorded_command" && f.sequence==Some(1))
    );
    let mut bounded = two_activities("alpha", "beta").max_steps(1);
    assert!(matches!(
        bounded.run_workflow("two", ()).await,
        Err(Error::Testing(TestingError::StepLimit(1)))
    ));
    assert!(bounded.last_history().is_some());
}

#[tokio::test]
async fn pending_history_and_terminal_result_changes_have_distinct_outcomes() {
    let mut original = two_activities("alpha", "beta");
    original.run_workflow("two", ()).await.unwrap();
    let mut export = original.last_history().unwrap().export();
    let events = export["history_events"].as_array_mut().unwrap();
    // Event positions are independent of durable workflow command sequences.
    for (index, event) in events.iter_mut().enumerate() {
        event["sequence"] = json!(900 + index);
    }
    let mut changed = WorkflowEnvironment::new().unwrap();
    changed.register_workflow("two", |ctx, _| async move {
        ctx.activity("alpha", json!([])).await?;
        ctx.activity("beta", json!([])).await?;
        Ok(json!("changed output"))
    });
    let history = WorkflowHistory::from_export(export.clone()).unwrap();
    assert!(
        matches!(changed.replay(&history),Err(Error::NonDeterministicReplay(f)) if f.reason=="workflow_result_mismatch" && f.sequence==Some(3))
    );
    let events = export["history_events"].as_array_mut().unwrap();
    events.truncate(2); // Started + first ActivityScheduled, still pending.
    let pending = WorkflowHistory::from_export(export).unwrap();
    let report = original.replay(&pending).unwrap();
    assert!(!report.completed);
    assert!(report.commands.is_empty());
}

#[tokio::test]
async fn tracked_exports_cold_replay_marked_and_unmarked_workflows() {
    let mut candidate = WorkflowEnvironment::new().unwrap();
    candidate.register_workflow("pricing", |ctx, _| async move {
        ctx.sleep(Duration::from_secs(2)).await?;
        let changed = ctx.patched("pricing-v2")?;
        assert_eq!(ctx.patched("pricing-v2")?, changed);
        Ok(json!(changed))
    });
    for marked in [false, true] {
        let mut producer = WorkflowEnvironment::new().unwrap();
        producer.register_workflow("pricing", move |ctx, _| async move {
            ctx.sleep(Duration::from_secs(2)).await?;
            Ok(json!(marked && ctx.patched("pricing-v2")?))
        });
        assert_eq!(
            producer.run_workflow("pricing", ()).await.unwrap(),
            json!(marked)
        );
        let mut bundle = producer.last_history().unwrap().export();
        let events = bundle["history_events"].as_array_mut().unwrap();
        for (index, event) in events.iter_mut().enumerate() {
            event["sequence"] = json!(index + 1);
        }
        assert_eq!(events[2]["event_type"], "TimerFired");
        if marked {
            assert_eq!(events[3]["event_type"], "VersionMarkerRecorded");
            events[3]["payload"]["staged_workflow_patch"] = json!(true);
        }
        let head = events.len();
        bundle["schema_version"] = json!(3);
        bundle["workflow"]["last_history_sequence"] = json!(head);
        bundle["workflow_task_turns"] = json!([
            {"turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2},
            {"turn_sequence": 2, "history_start_sequence": 3, "history_end_sequence": head},
        ]);
        bundle["workflow_task_turn_inputs"] = json!([{"history_sequence": 3, "turn_sequence": 2}]);
        if marked {
            assert!(matches!(
                WorkflowHistory::from_tracked_export(bundle.clone(), &[]),
                Err(Error::UnsupportedStagedWorkflowPatch {
                    recorded_version: 1,
                    ..
                })
            ));
        }
        let imported =
            WorkflowHistory::from_tracked_export(bundle.clone(), &["pricing-v2"]).unwrap();
        assert_eq!(imported.export(), bundle);
        let report = candidate.replay(&imported).unwrap();
        assert!(report.completed);
        assert_eq!(report.commands.len(), 1);
        assert_eq!(report.commands[0]["type"], "complete_workflow");

        // A snapshot can include the timer fire before a worker has applied it.
        bundle["history_events"].as_array_mut().unwrap().truncate(3);
        bundle["history_complete"] = json!(false);
        bundle["workflow"]["last_history_sequence"] = json!(3);
        bundle["workflow_task_turns"][1]["history_end_sequence"] = json!(null);
        bundle["workflow_task_turn_inputs"] = json!([]);
        let before_application =
            WorkflowHistory::from_tracked_export(bundle.clone(), &["pricing-v2"]).unwrap();
        assert_eq!(before_application.export(), bundle);
        let pending = candidate.replay(&before_application).unwrap();
        assert!(!pending.completed);
        assert!(pending.commands.is_empty());
    }
}

#[tokio::test]
async fn legacy_offline_replay_refuses_to_discard_tracked_turns() {
    let mut env = two_activities("alpha", "beta");
    env.run_workflow("two", ()).await.unwrap();
    let mut export = env.last_history().unwrap().export();
    export["schema_version"] = json!(3);
    export["workflow_task_turns"] = json!([]);
    export["workflow_task_turn_inputs"] = json!([]);
    assert!(WorkflowHistory::from_export(export.clone()).is_ok());

    export["workflow_task_turns"] = json!([{
        "turn_sequence": 1, "history_start_sequence": 1, "history_end_sequence": 2
    }]);
    assert!(matches!(
        WorkflowHistory::from_export(export.clone()),
        Err(Error::Testing(TestingError::InvalidHistory(reason)))
            if reason.contains("logical workflow turns")
    ));
    assert!(matches!(
        WorkflowHistory::from_history("two", (), export),
        Err(Error::Testing(TestingError::InvalidHistory(reason)))
            if reason.contains("logical workflow turns")
    ));
}

#[tokio::test]
async fn redacted_payloads_new_local_commands_and_unsupported_simulations_are_refused() {
    let mut env = two_activities("alpha", "beta");
    env.run_workflow("two", ()).await.unwrap();
    let mut export = env.last_history().unwrap().export();
    export["redaction"] = json!({"paths":["payloads.arguments.data"]});
    assert!(matches!(
        WorkflowHistory::from_export(export),
        Err(Error::Testing(TestingError::InvalidHistory(_)))
    ));
    let mut export = env.last_history().unwrap().export();
    export["history_events"][2]["payload"]["result"] = json!(null);
    assert!(matches!(
        WorkflowHistory::from_export(export),
        Err(Error::Testing(TestingError::InvalidHistory(_)))
    ));
    let mut local = WorkflowEnvironment::new().unwrap();
    local.register_workflow("local", |ctx, _| async move {
        ctx.local_activity("a", ()).await
    });
    let empty = WorkflowHistory::from_history("local", (), json!([])).unwrap();
    assert!(
        matches!(local.replay(&empty),Err(Error::NonDeterministicReplay(f)) if f.reason=="unrecorded_command")
    );
    let mut timeout = WorkflowEnvironment::new().unwrap();
    timeout.register_workflow("timeout", |ctx, _| async move {
        ctx.activity_with_options(
            "a",
            ActivityOptions::new().start_to_close_timeout(Duration::from_secs(1)),
            (),
        )
        .await
    });
    timeout.register_activity("a", |_, _| async { Ok(json!("in time")) });
    assert_eq!(
        timeout.run_workflow("timeout", ()).await.unwrap(),
        json!("in time")
    );
}

#[tokio::test]
async fn typed_worker_registrations_and_lossless_avro_values_are_preserved() {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.worker_mut()
        .register_typed_activity("typed", |_, value: u64| async move { Ok(value) });
    env.worker_mut()
        .register_typed_workflow("typed", |ctx, value: u64| async move {
            ctx.activity_typed::<_, u64>("typed", value).await
        });
    assert_eq!(
        env.run_workflow("typed", i64::MAX as u64).await.unwrap(),
        json!(i64::MAX)
    );
    assert!(env.replay(env.last_history().unwrap()).unwrap().completed);
    assert!(matches!(
        env.run_workflow("typed", u64::MAX).await,
        Err(Error::Codec(_))
    ));
    assert!(
        env.last_history().is_none(),
        "invalid new input must not expose the previous run as its history"
    );
    env.register_activity_avro_value("bytes", |_, args| async move {
        let durable_workflow::AvroValue::Array(mut values) = args else {
            panic!("normalized args");
        };
        Ok(values.remove(0))
    });
    let value = durable_workflow::AvroValue::Bytes(vec![0, 255, 128]);
    assert_eq!(
        env.run_activity_avro_value("bytes", value.clone())
            .await
            .unwrap(),
        value
    );
}

#[tokio::test]
async fn callback_routing_and_heartbeat_lifetime_match_the_authored_attempt() {
    let mut env = WorkflowEnvironment::new().unwrap();
    let retained = Arc::new(std::sync::Mutex::new(None));
    let save = retained.clone();
    env.register_activity("route", move |ctx, _| {
        let save = save.clone();
        async move {
            assert!(ctx.heartbeat(()).await?.heartbeat_recorded);
            let result = json!(ctx.task_queue);
            *save.lock().unwrap() = Some(ctx);
            Ok(result)
        }
    });
    env.register_workflow("route", |ctx, _| async move {
        ctx.activity_with_options("route", ActivityOptions::new().task_queue("custom"), ())
            .await
    });
    assert_eq!(
        env.run_workflow("route", ()).await.unwrap(),
        json!("custom")
    );
    let retained = retained.lock().unwrap().take().unwrap();
    assert!(!retained.heartbeat(()).await.unwrap().heartbeat_recorded);
}

#[tokio::test]
async fn metadata_updates_and_ordered_parallel_commands_replay_canonically() {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_activity("echo", |_, args| async move { Ok(args[0].clone()) });
    env.register_workflow("parallel", |ctx, _| async move {
        ctx.upsert_memo(json!({"stage":"before"}))?;
        ctx.upsert_search_attributes(
            durable_workflow::SearchAttributeUpdate::new()
                .keyword("stage", "running")
                .unwrap(),
        )?;
        let values = ctx
            .parallel(vec![
                ParallelOperation::activity("echo", json!(["a"])),
                ParallelOperation::activity("echo", json!(["b"])),
            ])
            .await?;
        assert_eq!(
            values,
            vec![
                ParallelResult::Activity(json!("a")),
                ParallelResult::Activity(json!("b"))
            ]
        );
        ctx.upsert_memo(json!({"stage":null,"done":true}))?;
        Ok(json!("done"))
    });
    assert_eq!(
        env.run_workflow("parallel", ()).await.unwrap(),
        json!("done")
    );
    assert!(env.replay(env.last_history().unwrap()).unwrap().completed);
}

fn history_limit_fanout(count: usize) -> WorkflowEnvironment {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_workflow("history.fanout", move |ctx, args| async move {
        let size = args[1].as_u64().unwrap() as usize;
        let payload = "x".repeat(size);
        let operations = (0..count)
            .map(|_| ParallelOperation::activity("history.length", json!([payload])))
            .collect();
        let results = ctx.join(operations).await?;
        Ok(json!([results.len(), results.len() * size]))
    });
    env
}

// durable-workflow/.github#228: native Server 3.13.0 with
// DW_V2_LIMIT_HISTORY_TRANSACTION_BYTES=65536 refused this 40 x 4 KB fan-out's
// completion with 409 history_transaction_limit_exceeded, and the worker
// recorded one structural-limit WorkflowFailed in place of the refused
// commands. Replaying the export reproduces those commands, not a divergence.
#[tokio::test]
async fn a_recorded_structural_limit_failure_replays_to_the_refused_commands() {
    let export: durable_workflow::Value = serde_json::from_str(include_str!(
        "fixtures/history-transaction-limit-recorded-export.json"
    ))
    .unwrap();
    let types: Vec<_> = export["history_events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        ["StartAccepted", "WorkflowStarted", "WorkflowFailed"]
    );
    let history = WorkflowHistory::from_export(export.clone()).unwrap();
    let report = history_limit_fanout(40).replay(&history).unwrap();
    assert!(report.completed, "the recorded failure closed the run");
    assert_eq!(report.commands.len(), 40);
    assert!(report
        .commands
        .iter()
        .all(|command| command["type"] == "schedule_activity"
            && command["activity_type"] == "history.length"));

    // Any other recorded failure still requires the workflow's own decision.
    let mut ordinary = export;
    let failed = &mut ordinary["history_events"][2]["payload"];
    failed["failure_category"] = json!("application");
    failed["exception_type"] = json!("RuntimeException");
    let history = WorkflowHistory::from_export(ordinary).unwrap();
    assert!(matches!(
        history_limit_fanout(40).replay(&history),
        Err(Error::NonDeterministicReplay(failure)) if failure.reason == "unrecorded_command"
    ));
}

fn charge(amount: durable_workflow::Value, local: bool) -> WorkflowEnvironment {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_workflow("charge", move |ctx, _| {
        let order = json!([{"order": "o-1", "amount": amount}]);
        async move {
            if local {
                ctx.local_activity("charge", order).await
            } else {
                let paid = ctx.activity("charge", order.clone());
                let again = ctx.activity("charge", order);
                paid.await?;
                again.await
            }
        }
    });
    env.register_activity("charge", |_, _| async { Ok(json!("paid")) });
    env
}

// durable-workflow/.github#879
#[tokio::test]
async fn replay_reports_changed_arguments_unless_they_are_accepted() {
    for local in [false, true] {
        let mut original = charge(json!(4200), local);
        original.run_workflow("charge", ()).await.unwrap();
        let history = original.last_history().unwrap();
        for same in [json!(4200), json!(4200.0)] {
            assert!(charge(same, local).replay(history).unwrap().completed);
        }
        let Error::NonDeterministicReplay(failure) =
            charge(json!(null), local).replay(history).unwrap_err()
        else {
            panic!("a changed argument must be reported as a divergence");
        };
        assert_eq!(failure.reason, "activity_identity_mismatch");
        assert_eq!(failure.sequence, Some(1));
        let kind = if local { "local activity" } else { "activity" };
        for text in [
            format!("The arguments of {kind} \"charge\" (step 1) differ"),
            "\n  [0].amount: 4200 -> null\n".to_string(),
            "accept_changed_arguments([\"charge\"])".to_string(),
        ] {
            assert!(failure.message.contains(&text), "{}", failure.message);
        }
        let accepting = charge(json!(null), local).accept_changed_arguments(["charge"]);
        let report = accepting.replay(history).unwrap();
        assert!(report.completed);
        assert!(report.arguments_not_compared.is_empty());
        assert!(charge(json!(null), local)
            .accept_changed_arguments(["ship"])
            .replay(history)
            .is_err());
    }
}

#[tokio::test]
async fn replay_names_the_steps_whose_arguments_it_cannot_read() {
    let mut original = charge(json!(4200), true);
    original.run_workflow("charge", ()).await.unwrap();
    let mut export = original.last_history().unwrap().export();
    for event in export["history_events"].as_array_mut().unwrap() {
        if event["payload"]["activity"].is_object() {
            event["payload"]["activity"]["arguments"] = json!({"codec": "avro", "blob": "AAAA"});
        }
    }
    let history = WorkflowHistory::from_export(export).unwrap();
    let report = charge(json!(1), true).replay(&history).unwrap();
    assert_eq!(
        report.arguments_not_compared,
        ["local activity \"charge\" (step 1)"]
    );
}

fn spawn_child(amount: durable_workflow::Value) -> WorkflowEnvironment {
    let mut env = WorkflowEnvironment::new().unwrap();
    env.register_workflow("parent", move |ctx, _| {
        let args = json!([{"amount": amount}]);
        async move {
            let child = ctx
                .start_child_workflow(
                    "child",
                    durable_workflow::ChildWorkflowOptions::new("default"),
                    args,
                )
                .await?;
            Ok(child.result)
        }
    });
    env.mock_child_workflow("child", |_| async { Ok(json!("ok")) });
    env
}

// durable-workflow/server#2042
#[tokio::test]
async fn replay_reports_changed_child_workflow_arguments_unless_accepted() {
    let mut original = spawn_child(json!(4200));
    original.run_workflow("parent", ()).await.unwrap();
    let history = original.last_history().unwrap();

    for same in [json!(4200), json!(4200.0)] {
        let report = spawn_child(same).replay(history).unwrap();
        assert!(report.completed);
        assert!(report.arguments_not_compared.is_empty());
    }

    let Error::NonDeterministicReplay(failure) =
        spawn_child(json!(null)).replay(history).unwrap_err()
    else {
        panic!("a changed child workflow argument must be reported as a divergence");
    };
    assert_eq!(failure.reason, "activity_identity_mismatch");
    assert_eq!(failure.sequence, Some(1));
    for text in [
        "The arguments of child workflow \"child\" (step 1) differ",
        "\n  [0].amount: 4200 -> null\n",
        "accept_changed_arguments([\"child\"])",
    ] {
        assert!(failure.message.contains(text), "{}", failure.message);
    }

    let report = spawn_child(json!(null))
        .accept_changed_arguments(["child"])
        .replay(history)
        .unwrap();
    assert!(report.completed);
    assert!(report.arguments_not_compared.is_empty());

    assert!(spawn_child(json!(null))
        .accept_changed_arguments(["other"])
        .replay(history)
        .is_err());

    // Histories from older Server versions lack `ChildWorkflowScheduled.payload.arguments`:
    // replay stays valid and reports the child step in `arguments_not_compared`.
    let mut export = history.export();
    for event in export["history_events"].as_array_mut().unwrap() {
        if event["event_type"] == "ChildWorkflowScheduled"
            || event["type"] == "ChildWorkflowScheduled"
        {
            event["payload"]
                .as_object_mut()
                .unwrap()
                .remove("arguments");
        }
    }
    let older = WorkflowHistory::from_export(export).unwrap();
    let report = spawn_child(json!(1)).replay(&older).unwrap();
    assert!(report.completed);
    assert_eq!(
        report.arguments_not_compared,
        ["child workflow \"child\" (step 1)"]
    );
}

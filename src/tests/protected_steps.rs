//! What leaves a worker or reaches a caller while payload protection is on.
use super::*;
use crate::payload_protection::{PayloadProtection, ProtectionContext, ProtectionError};

const NAMESPACE: &str = "tenant-a";
const NAME: &str = "Ada Lovelace";

fn client(server: &MockWorkerServer, protected: bool) -> Client {
    let builder = Client::builder(server.base_url()).namespace(NAMESPACE);
    if protected {
        let keys = [("fixture".to_owned(), [17; 32])];
        let protection = PayloadProtection::new(keys, Some("fixture".into())).unwrap();
        builder.payload_protection(Arc::new(protection))
    } else {
        builder
    }
    .build()
    .unwrap()
}

fn sealed(value: &AvroValue, namespace: &str, key: &str, boundary: Boundary) -> Value {
    let protection = PayloadProtection::new([(key.into(), [17; 32])], Some(key.into())).unwrap();
    let context = ProtectionContext::new(namespace, boundary).unwrap();
    serde_json::to_value(protection.protect(value, context).unwrap()).unwrap()
}

fn task(protected: bool, history: Vec<HistoryEvent>) -> WorkflowTask {
    let mut task = workflow_task("steps", history, DEFAULT_CODEC);
    if protected {
        let none = AvroValue::Array(vec![]);
        task.arguments = Some(sealed(&none, NAMESPACE, "fixture", Boundary::WorkflowInput));
    }
    task
}

fn started() -> HistoryEvent {
    let mut started = history_event("WorkflowStarted", json!({}));
    started.raw.insert("namespace".into(), json!(NAMESPACE));
    started.raw.insert("id".into(), json!("event-1"));
    started.raw.insert("sequence".into(), json!(1));
    started
}

fn scope_opened() -> HistoryEvent {
    let mut opened = history_event(
        "CancellationScopeOpened",
        json!({"schema":"durable-workflow.cancellation-scope/v1", "workflow_run_id":"run-steps",
            "sequence":1, "scope_id":"scope-one", "parent_scope_id":"root", "shield_parent":false}),
    );
    opened.raw.insert("namespace".into(), json!(NAMESPACE));
    opened.raw.insert("id".into(), json!("event-2"));
    opened.raw.insert("sequence".into(), json!(2));
    opened
}

/// The run ends at the step, also in a scope, and the workflow doesn't see the
/// error: this one handles every error and would go on.
#[tokio::test]
async fn a_step_that_protection_does_not_cover_ends_the_run() {
    for (step, wanted) in [
        ("local", "Payload protection doesn't cover local activities, so this workflow can't run one while protection is on."),
        ("session", "Payload protection doesn't cover worker sessions, so this workflow can't run an activity in one while protection is on."),
        ("signal", "Payload protection doesn't cover signals to other workflows, so this workflow can't send one while protection is on."),
        ("nexus", "Payload protection doesn't cover Nexus operations, so this workflow can't start one while protection is on."),
        ("append", "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on."),
        ("read", "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on."),
        ("close", "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on."),
        ("error", "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on."),
    ] {
        for in_scope in [false, true] {
            let server = MockWorkerServer::start();
            let mut worker = Worker::new(client(&server, true), "queue");
            worker.register_workflow("steps", move |ctx, _| async move {
                let place = if in_scope {
                    ctx.cancellation_scope(false, crate::tests::kept).await?.context().clone()
                } else {
                    ctx.clone()
                };
                ctx.side_effect(|| 7)?;
                let _handled = match step {
                    "local" => place.local_activity("render", json!([NAME])).await.is_ok(),
                    "session" => place
                        .activity("render", json!([NAME]))
                        .in_worker_session(crate::WorkerSessionOptions::new("s-1"))
                        .await
                        .is_ok(),
                    "signal" => place
                        .signal_external_workflow("other", "stop", json!([NAME]))
                        .await
                        .is_ok(),
                    "append" => {
                        let item = crate::WorkflowStreamAppendItem::new(NAME).unwrap();
                        place.append_workflow_stream("log", &[item], None).is_ok()
                    }
                    "read" => place.message_stream("inbox")?.receive(1).await.is_ok(),
                    "close" => place.close_workflow_stream("log", None).is_ok(),
                    "error" => place.error_workflow_stream("log", NAME, None).is_ok(),
                    _ => place
                        .call_nexus_service("endpoint", "service", "stop", json!([NAME]))
                        .await
                        .is_ok(),
                };
                ctx.activity("after", json!([])).await
            });
            let mut history = vec![started()];
            if in_scope {
                history.push(scope_opened());
            }
            let turn = worker
                .execute_workflow_turn(task(true, history), None, None)
                .await
                .unwrap();
            let crate::local_activity::WorkflowTurn::Decided(decision) = turn else {
                panic!("{step}: the task has to be answered");
            };
            let commands = decision.commands;
            let kinds: Vec<_> = commands.iter().map(|command| &command["type"]).collect();
            assert_eq!(kinds, ["record_side_effect", "fail_workflow"], "{step}");
            assert_eq!(commands[1]["message"], wanted);
            assert_eq!(commands[1]["non_retryable"], true, "{step}");
            assert!(!json!(commands).to_string().contains(NAME), "{step}");
        }
    }
}

/// What a workflow did before it opens a scope leaves the worker by itself.
#[tokio::test]
async fn commands_before_a_scope_leave_the_worker_encrypted() {
    for protected in [true, false] {
        let server = MockWorkerServer::start();
        let mut worker = Worker::new(client(&server, protected), "queue");
        worker.register_workflow("steps", |ctx, _| async move {
            ctx.side_effect(|| NAME.to_owned())?;
            ctx.get_version("change", 1, 1)?;
            let _open = ctx.start(ctx.activity("work", json!([NAME])));
            ctx.cancellation_scope(false, crate::tests::kept).await?;
            Ok(json!(null))
        });
        let mut task = task(protected, vec![]);
        task.lease_owner = Some("worker".into());
        task.workflow_task_attempt = 1;
        let decision = worker.execute_workflow_task_decision(task.clone()).unwrap();
        let prefix =
            crate::cooperative_cancellation::ScopePrefix::before_boundary(&decision).unwrap();
        // The answer of this Server doesn't matter here.
        let _ = prefix.checkpoint(&worker.client, &mut task, None).await;
        let path = "/api/worker/workflow-tasks/wft-steps/cancellation-scopes/checkpoint";
        let sent = server.request_bodies(path);
        let commands = &sent[0]["commands"];
        let kinds: Vec<_> = commands
            .as_array()
            .unwrap()
            .iter()
            .map(|command| command["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "record_side_effect",
                "record_version_marker",
                "schedule_activity"
            ]
        );
        for blob in [&commands[0]["result"], &commands[2]["arguments"]["blob"]] {
            let blob = blob.get("blob").unwrap_or(blob);
            let bytes = BASE64.decode(blob.as_str().unwrap()).unwrap();
            let readable = bytes
                .windows(NAME.len())
                .any(|part| part == NAME.as_bytes());
            assert_eq!(readable, !protected);
        }
    }
}

/// The Server must not give it a task that it can't run.
#[tokio::test]
async fn only_an_unprotected_worker_announces_what_protection_does_not_cover() {
    for protected in [true, false] {
        let server = MockWorkerServer::start();
        let mut worker = Worker::new(client(&server, protected), "queue");
        worker.register_workflow("steps", |_, _| async move { Ok(Value::Null) });
        worker.register().await.unwrap();
        let request = server.request_body("/api/worker/register");
        for ability in ["local_activities", "worker_sessions"] {
            let listed = request["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!(ability));
            assert_eq!(listed, !protected, "{ability}");
            assert_eq!(
                request["capability_manifest"][ability]["supported"], !protected,
                "{ability}"
            );
        }
    }
}

/// Workflow code can write a customer's name into the reason.
#[tokio::test]
async fn the_reason_of_a_scope_leaves_the_worker_only_without_protection() {
    for protected in [true, false] {
        let log = Arc::new(WorkerLogCapture::new(tracing::Level::WARN));
        let _logged = tracing::subscriber::set_default(log.clone());
        let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
            response_override: Some(|path| {
                path.ends_with("/complete").then(|| {
                    let done =
                        json!({"protocol_version":WORKER_PROTOCOL_VERSION,"outcome":"completed"});
                    ("200 OK", done.to_string())
                })
            }),
            ..Default::default()
        });
        let mut worker = Worker::new(client(&server, protected), "queue");
        worker.register_workflow("steps", |ctx, _| async move {
            let scope = ctx.cancellation_scope(false, crate::tests::kept).await?;
            scope.cancel_with_cleanup_timeout(Some(NAME), Duration::from_secs(30))?;
            scope.context().activity("work", json!([])).await
        });
        let commands = worker
            .execute_workflow_task(task(protected, vec![started(), scope_opened()]))
            .unwrap();
        assert_eq!(commands[0]["reason"], NAME);
        for _ in 0..2 {
            worker
                .client
                .complete_workflow_task("wft-steps", "worker", 1, commands.clone())
                .await
                .unwrap();
        }
        let logged = log.fields();
        let left_out = logged.matches("leaves it out").count();
        assert_eq!(left_out, usize::from(protected), "{logged}");
        assert!(!logged.contains(NAME), "{logged}");
        let sent = server.request_bodies("/api/worker/workflow-tasks/wft-steps/complete");
        let mut wanted = json!({"type":"request_scope_cancellation", "scope_id":"scope-one",
            "cleanup_timeout_seconds":30});
        if !protected {
            wanted["reason"] = json!(NAME);
        }
        assert_eq!(sent[0]["commands"][0], wanted);
        assert_eq!(sent[0].to_string().contains(NAME), !protected);
    }
}

/// An answer whose readable or encrypted part is wrong in one way.
fn answer(case: &str, boundary: Boundary) -> (Value, Value) {
    let value = AvroValue::String("from the envelope".into());
    let marker = json!({"$type":"protected", "version":1});
    let good = sealed(&value, NAMESPACE, "fixture", boundary);
    match case {
        "good" | "workflow" | "asked" => (marker, good),
        "plain" => (json!("plain"), good),
        "wider" => (json!({"$type":"protected", "version":1, "note":"x"}), good),
        "version" => (json!({"$type":"protected", "version":2}), good),
        "missing" => (marker, Value::Null),
        "readable" => (
            marker,
            encode_value_envelope(&json!("plain"), DEFAULT_CODEC).unwrap(),
        ),
        "boundary" => (
            marker,
            sealed(&value, NAMESPACE, "fixture", Boundary::SignalInput),
        ),
        "namespace" => (marker, sealed(&value, "tenant-b", "fixture", boundary)),
        "key" => (marker, sealed(&value, NAMESPACE, "another", boundary)),
        other => panic!("{other}"),
    }
}

fn answers(path: &str) -> Option<(&'static str, String)> {
    let path = path.split('?').next().unwrap();
    let parts: Vec<_> = path.strip_prefix("/api/workflows/")?.split('/').collect();
    let case = parts[0];
    let workflow = if case == "workflow" { "another" } else { case };
    let asked = |name| if case == "asked" { "another" } else { name };
    let body = match parts.get(1).copied() {
        None | Some("runs") => {
            let (output, envelope) = answer(case, Boundary::WorkflowResult);
            json!({"namespace":NAMESPACE, "status":"Completed", "workflow_id":workflow, "run_id":"run",
                "output":output, "output_envelope":envelope})
        }
        Some("query") => {
            let (result, envelope) = answer(case, Boundary::QueryResult);
            json!({"namespace":NAMESPACE, "workflow_id":workflow, "query_name":asked("state"),
                "result":result, "result_envelope":envelope})
        }
        _ => {
            let (result, envelope) = answer(case, Boundary::UpdateResult);
            json!({"namespace":NAMESPACE, "workflow_id":workflow, "update_id":asked("update-one"), "update_name":asked("change"),
                "update_status":"completed", "result":result, "result_envelope":envelope})
        }
    };
    Some(("200 OK", body.to_string()))
}

#[tokio::test]
async fn an_answer_counts_only_with_its_own_envelope() {
    let server = MockWorkerServer::start_with_behavior(MockWorkerBehavior {
        response_override: Some(answers),
        ..Default::default()
    });
    let client = client(&server, true);
    for (case, refusal) in [
        ("good", None),
        ("plain", Some(ProtectionError::ProtectionRequired)),
        ("wider", Some(ProtectionError::ProtectionRequired)),
        ("version", Some(ProtectionError::ProtectionRequired)),
        ("missing", Some(ProtectionError::ProtectionRequired)),
        ("readable", Some(ProtectionError::ProtectionRequired)),
        ("boundary", Some(ProtectionError::AuthenticationFailed)),
        ("namespace", Some(ProtectionError::AuthenticationFailed)),
        ("key", Some(ProtectionError::KeyUnavailable)),
        ("workflow", Some(ProtectionError::AuthenticationFailed)),
        ("asked", Some(ProtectionError::AuthenticationFailed)),
    ] {
        let run = client.workflow_handle(case, None);
        let value = AvroValue::String("from the envelope".into());
        let typed = [
            ("query", run.query_avro_value("state", ()).await),
            ("update", run.update_avro_value("change", (), None).await),
            (
                "outcome",
                run.update_outcome_avro_value("update-one", None).await,
            ),
            ("result", run.result_avro_value(Default::default()).await),
        ];
        let json = [
            ("query", run.query("state", ()).await),
            ("update", run.update("change", (), None).await),
            ("outcome", run.update_outcome("update-one", None).await),
            ("result", run.result(Default::default()).await),
        ];
        let json = json
            .map(|(read, answer)| (read, answer.map(|v| AvroValue::from_serialize(&v).unwrap())));
        for (read, answer) in typed.into_iter().chain(json) {
            match (&refusal, answer) {
                (None, Ok(read_value)) => assert_eq!(read_value, value, "{read}"),
                (Some(_), Err(Error::UnrecognizedUpdateOutcome { .. })) if read == "outcome" => {}
                // The result isn't asked for by a name.
                (Some(_), Ok(_)) if (read, case) == ("result", "asked") => {}
                (Some(wanted), Err(Error::PayloadProtection(refused))) => {
                    assert_eq!(refused, *wanted, "{read} {case}");
                }
                (_, answer) => panic!("{read} {case}: {answer:?}"),
            }
        }
    }
}

#[tokio::test]
async fn only_positions_in_message_streams_leave_a_protected_worker() {
    let server = MockWorkerServer::start();
    let good = |field: &str| json!({"stream_name":"inbox", field:7});
    let send = |protected: bool, cursors: Value, waits: Value| {
        let client = client(&server, protected);
        let list = |value: Value| value.as_array().unwrap().clone();
        client.assert_protected_stream_positions(&list(cursors), &list(waits))
    };
    send(
        true,
        json!([good("through_position")]),
        json!([good("after_position")]),
    )
    .unwrap();
    for wrong in [
        json!({"stream_name":"inbox", "at":-1}),
        json!({"stream_name":"inbox", "at":1.5}),
        json!({"stream_name":"inbox", "at":1e30}),
        json!({"stream_name":"inbox", "at":u64::MAX}),
        json!({"stream_name":7, "at":1}),
        json!({"stream_name":"inbox"}),
        json!({"stream_name":"inbox", "at":1, "note":NAME}),
    ] {
        let named = |field: &str| {
            let mut entry = wrong.clone();
            if let Some(at) = entry.as_object_mut().unwrap().remove("at") {
                entry[field] = at;
            }
            json!([entry])
        };
        for (cursors, waits) in [
            (named("through_position"), json!([])),
            (json!([]), named("after_position")),
        ] {
            assert!(
                send(true, cursors.clone(), waits.clone()).is_err(),
                "{wrong}"
            );
            assert!(send(false, cursors, waits).is_ok(), "{wrong}");
        }
    }
}

//! sdk-rust#740: a scope is cancelled after a scope inside it. The histories
//! were recorded on Server 3.78.0: three by 6.17.0, which left the runs
//! standing, and the `stopping` ones with this change. A case is named
//! WHEN-WAIT-BY: when the outer cancellation comes, and who asks for it.

use super::*;

type Trace = Arc<Mutex<Vec<String>>>;

struct Order {
    ctx: WorkflowContext,
    trace: Trace,
    names: HashMap<String, &'static str>,
}

impl Order {
    /// Note how a step ended. Only a cancellation goes on as an error.
    fn note<T>(&self, step: &str, result: Result<T>) -> bool {
        let how = match &result {
            Ok(_) => "ok",
            Err(Error::CooperativeCancellationRequested(_)) => "run",
            Err(Error::CancellationScopeRequested(asked)) => self.names[asked.context.scope_id()],
            Err(error) => panic!("{step}: {error}"),
        };
        self.trace.lock().unwrap().push(format!("{step}:{how}"));
        result.is_ok()
    }

    async fn call(&self, at: &WorkflowContext, name: &str) -> bool {
        self.note(name, at.activity("step", json!([name])).await)
    }

    async fn wait(&self, at: &WorkflowContext, kind: &str) -> bool {
        match kind {
            "timer" => self.note("wait", at.sleep(Duration::from_secs(8)).await),
            _ => self.call(at, "wait").await,
        }
    }

    /// Both scopes handle their cancellation themselves.
    async fn run(&mut self, when: &str, wait: &str) -> Result<()> {
        let ctx = self.ctx.clone();
        ctx.cancellation_scope(false, |outer| self.outer(outer, when, wait))
            .await?;
        if !self.call(&ctx, "after").await {
            let _shield = ctx.cancellation_shield()?;
            self.call(&ctx, "clean-root").await;
        }
        Ok(())
    }

    async fn outer(&mut self, outer: WorkflowContext, when: &str, wait: &str) -> Result<()> {
        let scope = outer.current_cancellation_scope().unwrap();
        self.names.insert(scope.id().into(), "outer");
        outer
            .cancellation_scope(false, |inner| self.inner(&outer, inner, when, wait))
            .await?;
        if when == "self" {
            scope.cancel(Some("outer"))?;
        }
        let went_on = match when {
            "caught" => self.wait(&outer, wait).await,
            _ => self.call(&outer, "outer-next").await,
        };
        if !went_on {
            let _shield = outer.cancellation_shield()?;
            self.call(&outer, "clean-outer").await;
        }
        Ok(())
    }

    async fn inner(
        &mut self,
        outer: &WorkflowContext,
        inner: WorkflowContext,
        when: &str,
        wait: &str,
    ) -> Result<()> {
        let scope = inner.current_cancellation_scope().unwrap();
        self.names.insert(scope.id().into(), "inner");
        if when == "stopping" {
            let options = ActivityOptions::new()
                .cancellation_policy(CancellationPolicy::WaitCancellationCompleted)
                .heartbeat_timeout(Duration::from_secs(30))
                .start_to_close_timeout(Duration::from_secs(60));
            let slow = self
                .ctx
                .start(inner.activity_with_options("slow", options, json!([])));
            outer.sleep(Duration::from_secs(2)).await?;
            scope.cancel(Some("inner"))?;
            self.note("slow", slow.await);
        } else {
            scope.cancel(Some("inner"))?;
            let waited = inner.sleep(Duration::from_secs(600)).await;
            self.note("inner-wait", waited);
        }
        if when == "cleanup" {
            let _shield = outer.cancellation_shield()?;
            self.wait(&inner, wait).await;
            self.call(&inner, "second").await;
        }
        Ok(())
    }
}

fn recorded(name: &str) -> Value {
    let runs: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/outer-scope-cancellation.json"
    ))
    .unwrap();
    let mut run = runs[name].clone();
    for event in run["history"].as_array_mut().unwrap() {
        event["timestamp"] = event["recorded_at"].clone();
        event["namespace"] = json!("default");
    }
    run
}

fn decide(name: &str, run: &Value, events: &[Value]) -> (Result<WorkflowTaskDecision>, String) {
    let mut task = workflow_task(
        "overlap",
        serde_json::from_value(json!(events)).unwrap(),
        DEFAULT_CODEC,
    );
    task.workflow_id = run["workflow_id"].as_str().map(Into::into);
    task.run_id = run["run_id"].as_str().map(Into::into);
    let asked = events
        .iter()
        .find(|event| event["event_type"] == "CooperativeCancellationRequested")
        .map(|event| {
            let request = &event["payload"]["cancellation"];
            CancellationRequest {
                request_id: request["request_id"].as_str().unwrap().into(),
                requested_at: request["requested_at"].as_str().unwrap().into(),
                cleanup_deadline_at: request["cleanup_deadline_at"].as_str().unwrap().into(),
                history_refresh_page_token: Some("page".into()),
                context: None,
            }
        });
    let trace = Trace::default();
    let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "queue");
    let (steps, case) = (trace.clone(), name.to_owned());
    worker.register_workflow("overlap", move |ctx, _| {
        let (trace, case) = (steps.clone(), case.clone());
        async move {
            let mut parts = case.split('-');
            let (when, wait) = (parts.next().unwrap(), parts.next().unwrap());
            let mut order = Order {
                ctx,
                trace,
                names: HashMap::new(),
            };
            order.run(when, wait).await.map(|()| Value::Null)
        }
    });
    worker.register_update("overlap", "stop", |_, _| async { Ok(json!("asked")) });
    let decision = worker.execute_workflow_task_decision_with_cancellation(task, asked.as_ref());
    let steps = trace.lock().unwrap().join(" ");
    (decision, steps)
}

#[test]
fn a_run_that_6_17_0_left_standing_goes_on() {
    for (name, steps) in [
        ("caught-timer-update", "inner-wait:inner wait:outer"),
        (
            "cleanup-activity-run",
            "inner-wait:inner wait:ok second:ok outer-next:outer",
        ),
        ("self-none-self", "inner-wait:inner outer-next:outer"),
    ] {
        let run = recorded(name);
        let (decision, seen) = decide(name, &run, run["history"].as_array().unwrap());
        let commands = decision
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .commands;
        assert_eq!(seen, steps, "{name}");
        // The cleanup of the outer scope starts.
        assert_eq!(commands.len(), 1, "{name}");
        assert_eq!(commands[0]["type"], "schedule_activity", "{name}");
    }
}

/// The outer cancellation comes while the activity that takes the inner one is
/// still stopping. The inner one, which is on its way, arrives first.
#[test]
fn a_cancellation_that_is_on_its_way_arrives_first() {
    for name in ["stopping-none-update", "stopping-none-run"] {
        let run = recorded(name);
        let events = run["history"].as_array().unwrap();
        let find = |kind: &str| {
            let found = events.iter().position(|event| event["event_type"] == kind);
            found.unwrap_or_else(|| panic!("{name}: {kind}"))
        };
        let prepared = &events[find("CancellationScopeDeliveryPrepared")]["payload"];
        let (decision, _) = decide(name, &run, &events[..find("CancellationScopeDelivered")]);
        let intent = decision
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .cancellation_scope_delivery
            .unwrap_or_else(|| panic!("{name}: no delivery"));
        assert_eq!(intent.context.scope_id(), prepared["scope_id"], "{name}");
        assert_eq!(intent.boundary.request_id, prepared["request_id"], "{name}");
        assert_eq!(
            json!(intent.boundary.sequence),
            prepared["sequence"],
            "{name}"
        );
    }
}

#[test]
fn finished_runs_replay() {
    let steps = "slow:inner outer-next:outer clean-outer:ok";
    for (name, then) in [
        ("stopping-none-update", "after:ok"),
        ("stopping-none-run", "after:run clean-root:ok"),
    ] {
        let run = recorded(name);
        let events = run["history"].as_array().unwrap();
        let (decision, seen) = decide(name, &run, &events[..events.len() - 1]);
        decision.unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(seen, format!("{steps} {then}"), "{name}");
    }
}

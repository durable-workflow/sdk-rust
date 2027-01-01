//! Workflows that wait for conditions and read messages: for the live test, and
//! for the recorded runs in the corpus, so this code can't change.
use durable_workflow::{
    json, CancellationScope, ChildWorkflowOptions, ConditionWaitOptions, Error, ParallelOperation,
    ParallelResult, Result, Value, Worker, WorkflowContext,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const WORKFLOW_TYPE: &str = "corpus.condition-waits";
pub const HANDLES: &str = "corpus.awaited-handles";
pub const THEN_CANCELLED: &str = "corpus.condition-then-cancelled";

/// What replays saw that the first run hadn't.
pub type Differences = Arc<Mutex<Vec<String>>>;

struct Run {
    ctx: WorkflowContext,
    notes: Vec<Value>,
    differences: Differences,
}

impl Run {
    /// Records the messages that the workflow sees, and its time.
    fn note(&mut self, label: &str, value: Value) -> Result<()> {
        let seen = json!([
            label,
            value,
            self.ctx.signals("vote")?.len(),
            self.ctx.updates("edit")?.len(),
            self.ctx.replay_now()?.to_string(),
        ]);
        let first: Value = self.ctx.side_effect(|| seen.clone())?;
        if first != seen {
            let difference = format!("first {first}, on replay {seen}");
            self.differences.lock().unwrap().push(difference);
        }
        self.notes.push(first);
        Ok(())
    }

    async fn step(&mut self, label: &str) -> Result<()> {
        self.ctx.activity("echo", json!([label])).await?;
        self.note(label, Value::Null)
    }

    fn votes(&self, enough: usize) -> impl Fn() -> Result<bool> + Send + 'static {
        let ctx = self.ctx.clone();
        move || Ok(ctx.signals("vote")?.len() >= enough)
    }

    fn vote_member(&self, enough: usize) -> ParallelOperation {
        ParallelOperation::condition(options(&format!("votes-{enough}")), self.votes(enough))
    }
}

fn options(key: &str) -> ConditionWaitOptions {
    ConditionWaitOptions::new(key, format!("{key}-v1"))
}

fn timer(seconds: u64) -> ParallelOperation {
    ParallelOperation::timer(Duration::from_secs(seconds))
}

async fn waits(ctx: WorkflowContext, input: Value, differences: Differences) -> Result<Value> {
    let seconds = input[1].as_u64().unwrap_or(3600);
    let limit = Duration::from_secs(seconds);
    let mut run = Run {
        ctx: ctx.clone(),
        notes: Vec::new(),
        differences,
    };
    match input[0].as_str().unwrap() {
        "alone" => {
            run.step("first").await?;
            let wait = ctx.wait_condition(options("two").timeout(limit), run.votes(2));
            let outcome = wait.await?;
            run.note("ended", json!(outcome))?;
        }
        // The timer or two votes. The workflow goes on in the same task.
        "race" => {
            let members = vec![("late", timer(seconds)), ("two", run.vote_member(2))];
            let won = ctx.select_keyed(members).await?;
            run.note("won", json!(won.key))?;
            ctx.wait_condition(options("one"), run.votes(1)).await?;
            run.note("one", Value::Null)?;
        }
        "group" => {
            let edits = ctx.clone();
            let edited = move || Ok(!edits.updates("edit")?.is_empty());
            let members = vec![
                timer(3),
                run.vote_member(2),
                ParallelOperation::condition(options("edited"), edited),
            ];
            ctx.parallel(members).await?;
            run.note("all", Value::Null)?;
        }
        // Conditions that are true when the workflow reaches them.
        "already" => {
            ctx.sleep(limit).await?;
            ctx.wait_condition(options("one"), run.votes(1)).await?;
            run.note("alone", Value::Null)?;
            let members = vec![("late", timer(3600)), ("one", run.vote_member(1))];
            let won = ctx.select_keyed(members).await?;
            run.note("won", json!(won.key))?;
            let echo = ParallelOperation::activity("echo", json!(["beside"]));
            ctx.parallel(vec![run.vote_member(1), echo, run.vote_member(1)])
                .await?;
            run.note("all", Value::Null)?;
        }
        // Several messages that arrive after a step count together.
        "messages" => {
            run.step("first").await?;
            let reads = ctx.clone();
            let all =
                move || Ok(reads.signals("vote")?.len() >= 2 && reads.updates("edit")?.len() >= 2);
            ctx.wait_condition(options("all"), all).await?;
            run.note("all", Value::Null)?;
        }
        // Signals that are only read, while timers fire with or without a worker.
        "reads" => {
            for _ in 0..4 {
                ctx.sleep(limit).await?;
                run.note("slept", Value::Null)?;
            }
        }
        // A signal that arrived during a step, then the wait for it by name.
        "named" => {
            ctx.sleep(limit).await?;
            if input[2] == true {
                ctx.wait_condition(options("one"), run.votes(1)).await?;
            }
            let vote = ctx.wait_signal("vote").await?;
            run.note("vote", json!(vote))?;
        }
        _ => {
            let scope = ctx.cancellation_scope(false, kept).await?;
            let wait = scope
                .context()
                .wait_condition(options("two").timeout(limit), run.votes(2));
            let outcome = match wait.await {
                Err(Error::CancellationScopeRequested(_)) => json!("stopped"),
                outcome => json!(outcome?),
            };
            run.note("ended", outcome)?;
        }
    }
    run.step("last").await?;
    Ok(json!(run.notes))
}

/// The second vote ends the first condition. The second condition is open when
/// the run is cancelled, and the workflow cleans up.
async fn condition_then_cancelled(ctx: WorkflowContext) -> Result<Value> {
    let votes = |enough| {
        let ctx = ctx.clone();
        move || Ok(ctx.signals("vote")?.len() >= enough)
    };
    ctx.wait_condition(options("two"), votes(2)).await?;
    let seen = ctx.signals("vote")?.len();
    ctx.activity("echo", json!([seen])).await?;
    let day = Duration::from_secs(86_400);
    let stopped = ctx
        .wait_condition(options("nine").timeout(day), votes(9))
        .await;
    let _shield = ctx.cancellation_shield()?;
    ctx.activity("echo", json!(["release"])).await?;
    Ok(json!(stopped?))
}

/// Cancels the scope, and lets a step in it take the cancellation.
async fn stop(scope: &CancellationScope) -> Result<()> {
    scope.cancel(Some("stop"))?;
    match scope.context().sleep(Duration::from_secs(60)).await {
        Err(Error::CancellationScopeRequested(_)) => Ok(()),
        outcome => panic!("the step didn't take the cancellation: {outcome:?}"),
    }
}

/// A race ends, and the workflow awaits a member of it with its handle.
async fn awaits_a_handle(
    ctx: WorkflowContext,
    input: Value,
    differences: Differences,
) -> Result<Value> {
    let mut run = Run {
        ctx: ctx.clone(),
        notes: Vec::new(),
        differences,
    };
    let (member, kind) = (input[0].as_str().unwrap(), input[1].as_str().unwrap());
    // The scope is cancelled before the race, or between it and the await.
    let scope = match kind {
        "wins" | "loses" | "cancelled" | "run-stops" => None,
        _ => Some(ctx.open_cancellation_scope(false).await?),
    };
    let at = scope.as_ref().map_or(&ctx, |scope| scope.context());
    let mut shield = None;
    if kind == "in-cleanup" {
        stop(scope.as_ref().unwrap()).await?;
        shield = Some(at.cancellation_shield()?);
        run.note("stopped", Value::Null)?;
    }
    let condition = |limit| {
        let votes = options("voted").timeout(Duration::from_secs(limit));
        ParallelOperation::condition(votes, run.votes(1))
    };
    let first = match member {
        "condition" => condition(input[2].as_u64().unwrap()),
        "activity" => ParallelOperation::activity("slow", json!([])),
        "child" => {
            let here = ChildWorkflowOptions::new(input[4].as_str().unwrap());
            ParallelOperation::child_workflow("corpus.slow-child", here, json!([]))
        }
        _ => timer(3),
    };
    let other = match (member, kind) {
        ("timer", _) => ParallelOperation::activity("echo", json!([])),
        (_, "wins" | "in-cleanup" | "before-cleanup") => timer(60),
        _ => timer(1),
    };
    let race = at.select(vec![first, other]).await?;
    run.note("raced", json!(race.index))?;
    // The step ends before the workflow awaits it, or while it does.
    if let Some(pause) = input[3].as_u64() {
        ctx.sleep(Duration::from_secs(pause)).await?;
        run.note("paused", Value::Null)?;
    }
    match kind {
        "cancelled" => race.handles[0].cancel().await?,
        "before-cleanup" => {
            stop(scope.as_ref().unwrap()).await?;
            run.note("stopped", Value::Null)?;
        }
        // The cancellation arrives while the new wait is open. In the cleanup,
        // `input[5]` is a shield.
        "scope-stops" | "run-stops" | "run-stops-scope" => {
            let stopped = race.handles[0].await_result().await;
            assert!(stopped.is_err(), "{stopped:?}");
            run.note("stopped", Value::Null)?;
        }
        // The same, but another step takes the cancellation.
        "scope-stops-beside" => {
            let waiting = at.start(race.handles[0].await_result());
            let stopped = at.sleep(Duration::from_secs(60)).await;
            assert!(stopped.is_err(), "{stopped:?}");
            let stopped = waiting.await;
            assert!(stopped.is_err(), "{stopped:?}");
            run.note("stopped", Value::Null)?;
        }
        // The workflow awaits the condition only in the cleanup, or its new wait
        // has ended before.
        "scope-stops-before" | "scope-stops-after" | "run-stops-scope-before" => {
            if kind == "scope-stops-after" {
                let limit = race.handles[0].await_result().await?;
                run.note("ended", json!(format!("{limit:?}")))?;
            }
            let stopped = at.sleep(Duration::from_secs(60)).await;
            assert!(stopped.is_err(), "{stopped:?}");
            run.note("stopped", Value::Null)?;
        }
        _ => {}
    }
    if input[5] == true {
        shield = Some(at.cancellation_shield()?);
    }
    for label in ["awaited", "again"] {
        let ended = match race.handles[0].await_result().await {
            Ok(ParallelResult::Condition(ended)) => json!(ended),
            Ok(_) => json!("ended"),
            Err(Error::DurableOperationCancelled(_)) => json!("cancelled"),
            Err(Error::CancellationScopeRequested(_)) => json!("scope cancelled"),
            Err(error) => return Err(error),
        };
        // The result of a cancelled run doesn't show that.
        if kind.starts_with("run-stops-scope") {
            assert_eq!(ended, "scope cancelled");
        }
        run.note(label, ended)?;
    }
    drop(shield);
    run.step("last").await?;
    Ok(json!(run.notes))
}

/// Registers the workflows and returns what the replays saw differently.
pub fn register(worker: &mut Worker) -> Differences {
    worker.register_workflow(THEN_CANCELLED, |ctx, _| condition_then_cancelled(ctx));
    let differences = Differences::default();
    let found = differences.clone();
    worker.register_workflow(WORKFLOW_TYPE, move |ctx, input| {
        waits(ctx, input, found.clone())
    });
    let found = differences.clone();
    worker.register_workflow(HANDLES, move |ctx, input| {
        awaits_a_handle(ctx, input, found.clone())
    });
    for workflow in [WORKFLOW_TYPE, THEN_CANCELLED, HANDLES] {
        worker.register_update(workflow, "edit", |ctx, _| async move {
            Ok(json!(ctx.signals("vote").len()))
        });
        worker.register_update(workflow, "stop", |ctx, _| async move {
            let scope = ctx.cancellation_scope_id().unwrap_or_default();
            ctx.request_scope_cancellation(&scope, Some("stop"))?;
            Ok(Value::Null)
        });
        worker
            .declare_workflow_signal::<Vec<Value>>(workflow, "vote")
            .unwrap();
    }
    worker.register_activity("echo", |_, input| async move { Ok(input) });
    differences
}

/// Opens a scope and keeps its handle for later code.
async fn kept(
    ctx: durable_workflow::WorkflowContext,
) -> durable_workflow::Result<durable_workflow::CancellationScope> {
    Ok(ctx.current_cancellation_scope().unwrap())
}

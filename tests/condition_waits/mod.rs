//! Workflows that wait for conditions and read messages: for the live test, and
//! for the recorded runs in the corpus. Some of those began on Server 3.76.0
//! with SDK 6.16.0 and ended on Server 3.77.0, so this code can't change.
use durable_workflow::{
    json, ConditionWaitOptions, Error, ParallelOperation, Result, Value, Worker, WorkflowContext,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const WORKFLOW_TYPE: &str = "corpus.condition-waits";
pub const THEN_SCOPE: &str = "corpus.wait-then-scope";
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
            let scope = ctx.open_cancellation_scope(false).await?;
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

/// Waits for a signal, or for a condition that a signal or an update makes
/// true, and then at once opens a scope with a timer. Server 3.76.0 recorded
/// the scope before the signal that ended the wait. The timer's length holds
/// what the workflow saw, so a replay that sees something else fails.
async fn wait_then_scope(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let reads = ctx.clone();
    let seen = move || -> Result<(usize, usize)> {
        Ok((reads.signals("vote")?.len(), reads.updates("edit")?.len()))
    };
    let options = || ConditionWaitOptions::new("seen", "v1").timeout(Duration::from_secs(3600));
    let check = seen.clone();
    match input[0].as_str().unwrap_or_default() {
        "signal" => {
            ctx.wait_signal("vote").await?;
        }
        "condition" => {
            ctx.wait_condition(options(), move || Ok(check()?.0 > 0))
                .await?;
        }
        _ => {
            ctx.wait_condition(options(), move || Ok(check()?.1 > 0))
                .await?;
        }
    }
    let (votes, edits) = seen()?;
    let scope = ctx.open_cancellation_scope(false).await?;
    let length = input[1].as_u64().unwrap_or(20) + 10 * votes as u64 + edits as u64;
    let slept = scope.context().sleep(Duration::from_secs(length)).await;
    let cancelled = slept.is_err();
    let _shield = match slept {
        Err(error) if error.is_cancellation() => Some(ctx.cancellation_shield()?),
        slept => slept.map(|()| None)?,
    };
    ctx.activity("echo", json!(["after"])).await?;
    Ok(json!([votes, edits, cancelled]))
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

/// Registers the workflows and returns what the replays saw differently.
pub fn register(worker: &mut Worker) -> Differences {
    worker.register_workflow(THEN_SCOPE, wait_then_scope);
    worker.register_workflow(THEN_CANCELLED, |ctx, _| condition_then_cancelled(ctx));
    let differences = Differences::default();
    let found = differences.clone();
    worker.register_workflow(WORKFLOW_TYPE, move |ctx, input| {
        waits(ctx, input, found.clone())
    });
    for workflow in [WORKFLOW_TYPE, THEN_SCOPE, THEN_CANCELLED] {
        worker.register_update(workflow, "edit", |ctx, _| async move {
            Ok(json!(ctx.signals("vote").len()))
        });
        worker.register_update(workflow, "stop", |ctx, _| async move {
            let scope = ctx.cancellation_scope_id().unwrap_or_default();
            ctx.request_scope_cancellation(&scope, Some("stop"))?;
            Ok(Value::Null)
        });
        worker
            .declare_workflow_signals(workflow, &["vote"])
            .unwrap();
    }
    worker.register_activity("echo", |_, input| async move { Ok(input) });
    differences
}

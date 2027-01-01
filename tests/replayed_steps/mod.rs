//! Workflows in which a replay could take one step for another, or read another
//! time than the first run. Each task replays the run from its start.

use durable_workflow::{
    json, ActivityContext, ActivityOptions, ActivityRetryPolicy, CancellationPolicy,
    ChildWorkflowOptions, Client, ConditionWaitOptions, Error, ParallelOperation, Result,
    StartedCall, Value, Worker, WorkflowContext,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

/// Takes a step in a scope again after the scope's cancellation arrived. Then
/// the cleanup in the same scope begins with a timer.
pub const STEP_AGAIN: &str = "corpus.step-again-before-cleanup";
/// Reads its time beside a step, and returns what it read.
pub const TIME: &str = "corpus.time-beside-a-step";
/// Waits inside a scope for a step of the scope around it. Both are cancelled
/// at once, and the cleanup stands in the inner one.
pub const TWO_SCOPES: &str = "corpus.cleanup-of-two-scopes";
/// Goes on after the cancellation of a scope, with a step that the scope left
/// behind.
pub const LEFT: &str = "corpus.step-that-a-scope-left";
/// Cancels the innermost of several scopes and awaits a step there. The scopes
/// around it or the run are cancelled, too. Returns what it got in each of them,
/// from the inside out.
pub const NESTED: &str = "corpus.nested-cancellations";
/// Ends after a second.
pub const SUB: &str = "corpus.short-child";

const HOUR: Duration = Duration::from_secs(3600);

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

fn timer(count: u64) -> ParallelOperation {
    ParallelOperation::timer(seconds(count))
}

fn condition() -> ParallelOperation {
    ParallelOperation::condition(never(), || Ok(false))
}

fn work(how: &str) -> ParallelOperation {
    ParallelOperation::activity("work", json!([how]))
}

fn never() -> ConditionWaitOptions {
    ConditionWaitOptions::new("never", "sha256:never").timeout(HOUR)
}

async fn in_the_innermost(at: &WorkflowContext, step: &str, late: &str) -> Result<()> {
    let options = || ActivityOptions::new().task_queue(late);
    let activity = |options| at.activity_with_options("work", options, json!(["now"]));
    let child = ChildWorkflowOptions::new(late);
    let member = || ParallelOperation::activity_with_options("work", options(), json!(["now"]));
    let abandoned = || {
        options()
            .cancellation_policy(CancellationPolicy::Abandon)
            .schedule_to_close_timeout(HOUR)
    };
    async fn cancelled<T: Unpin>(
        at: &WorkflowContext,
        step: impl Future<Output = Result<T>> + Unpin,
    ) -> Result<()> {
        let started = at.start(step);
        at.sleep(seconds(1)).await?;
        at.current_cancellation_scope().unwrap().cancel(None)?;
        started.await.map(drop)
    }
    match step {
        "child" => cancelled(at, at.start_child_workflow(SUB, child, json!(["now"]))).await,
        "timer" => cancelled(at, at.sleep(seconds(4))).await,
        "group" => cancelled(at, at.parallel(vec![member(), member()])).await,
        "abandoned activity" => cancelled(at, activity(abandoned())).await,
        // An update cancels the scope while the workflow awaits the step.
        "awaited activity" => activity(options()).await.map(drop),
        _ => cancelled(at, activity(options())).await,
    }
}

fn in_scopes<'a>(
    at: WorkflowContext,
    input: &'a Value,
    left: u64,
    got: &'a Mutex<Vec<String>>,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let text = |index: usize| input[index].as_str().unwrap();
        let step = if left == 0 {
            in_the_innermost(&at, text(0), text(3)).await
        } else {
            let shielded = left == 1 && input[2] == true;
            at.cancellation_scope(shielded, |at| in_scopes(at, input, left - 1, got))
                .await?;
            if at.current_cancellation_scope().is_none() && input[1] != 1 {
                return Ok(());
            }
            at.sleep(HOUR).await
        };
        got.lock().unwrap().push(match step {
            Ok(()) => "its own end".into(),
            Err(error) if error.is_cancellation() => "the cancellation".into(),
            Err(error) => format!("{error:?}"),
        });
        Ok(())
    })
}

/// Takes the step in the innermost scope, the number of scopes, whether the
/// innermost one is shielded, and the task queue of the step.
async fn nested_cancellations(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let got = Mutex::default();
    in_scopes(ctx, &input, input[1].as_u64().unwrap(), &got).await?;
    Ok(json!(got.into_inner().unwrap()))
}

/// Starts the step, and awaits it after a shield in which the run is cancelled.
async fn awaited_late<T, F>(ctx: &WorkflowContext, step: F) -> Result<()>
where
    T: std::fmt::Debug + Unpin,
    F: Future<Output = Result<T>> + Unpin,
{
    let started = ctx.start(step);
    {
        let _shield = ctx.cancellation_shield()?;
        ctx.sleep(seconds(12)).await?;
    }
    // A replay, which knows that the cancellation arrives at the step, sees the same.
    let before = ctx.is_cancellation_requested()? || ctx.cancellation_context()?.is_some();
    ctx.throw_if_cancellation_requested()?;
    let noted = ctx.side_effect(|| before)?;
    assert!(!before && !noted);
    let stopped = started.await;
    assert!(ctx.is_cancellation_requested()? && ctx.cancellation_context()?.is_some());
    assert!(
        stopped.as_ref().is_err_and(Error::is_cancellation),
        "{stopped:?}"
    );
    Ok(())
}

/// Every one of these steps returns the scope's cancellation.
async fn step_again(at: &WorkflowContext, step: &str, queue: &str) -> Result<()> {
    match step {
        "activity" => at.activity("work", json!(["at once"])).await.map(drop),
        "timer" => at.sleep(seconds(1)).await,
        "child" => {
            let options = ChildWorkflowOptions::new(queue);
            let child = at.start_child_workflow(SUB, options, json!([]));
            child.await.map(drop)
        }
        "condition" => at.wait_condition(never(), || Ok(false)).await.map(drop),
        "signal" => at.wait_signal("never").await.map(drop),
        "group" => at.parallel(vec![timer(1), timer(1)]).await.map(drop),
        "race" => at.select(vec![work("at once"), timer(1)]).await.map(drop),
        _ => {
            let inner = at.cancellation_scope(false, |at| async move { at.sleep(HOUR).await });
            inner.await
        }
    }
}

async fn steps_again(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let text = |index: usize| input[index].as_str().unwrap().to_owned();
    let (step, cleanup, queue) = (text(0), text(1), text(2));
    let scoped = ctx.cancellation_scope(false, |at| async move {
        let race = at.select(vec![condition(), timer(1)]).await?;
        at.current_cancellation_scope().unwrap().cancel(None)?;
        assert!(at.sleep(HOUR).await.is_err());
        let again = match step.as_str() {
            "lost condition" => race.handles[0].await_result().await.map(drop),
            _ => step_again(&at, &step, &queue).await,
        };
        let cancelled = matches!(again, Err(Error::CancellationScopeRequested(_)));
        let _shield = at.cancellation_shield()?;
        match cleanup.as_str() {
            "timer" => at.sleep(seconds(1)).await?,
            "group" => drop(at.parallel(vec![timer(1), work("at once")]).await?),
            _ => drop(at.select(vec![timer(1), condition()]).await?),
        }
        Ok(cancelled)
    });
    let cancelled = scoped.await?;
    ctx.activity("work", json!(["at once"])).await?;
    Ok(json!(cancelled))
}

/// What the workflow read, and what a side effect recorded at the first read.
struct Reads {
    ctx: WorkflowContext,
    all: Mutex<Vec<(&'static str, String, String)>>,
}

impl Reads {
    fn note(&self, when: &'static str) -> Result<()> {
        let now = self.ctx.replay_now()?.to_string();
        let first = now.clone();
        let first = self.ctx.side_effect(move || first)?;
        self.all.lock().unwrap().push((when, first, now));
        Ok(())
    }

    /// Starts a step, and awaits it after `later`.
    async fn beside<F, T>(&self, step: F, later: Duration) -> Result<()>
    where
        F: Future<Output = Result<T>> + Unpin,
        T: Unpin,
    {
        let started: StartedCall<F> = self.ctx.start(step);
        self.note("started")?;
        self.ctx.sleep(later).await?;
        self.note("slept")?;
        started.await?;
        self.note("awaited")
    }
}

/// Leaves a child that takes its time to stop, and cancels its scope. Returns
/// whether the scope was cancelled before.
async fn leaves_a_child(
    at: WorkflowContext,
    how: String,
    options: ChildWorkflowOptions,
) -> Result<(WorkflowContext, bool)> {
    let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
    let fails = ParallelOperation::activity_with_options("work", once, json!(["fail once"]));
    let child = ParallelOperation::child_workflow(SUB, options, json!(["slow"]));
    match how.as_str() {
        "left race" => drop(at.select(vec![child, timer(1)]).await?),
        _ => {
            let group = vec![child, fails];
            let failed = match how.as_str() {
                "left group" => at.parallel(group).await,
                "left propagating group" => at.parallel_propagate(group).await,
                _ => at.parallel_cancel_remaining(group).await,
            };
            assert!(matches!(failed, Err(Error::ParallelFailed(_))));
        }
    }
    at.sleep(seconds(1)).await?;
    let asked = at.is_cancellation_requested()?;
    at.throw_if_cancellation_requested()?;
    at.current_cancellation_scope().unwrap().cancel(None)?;
    Ok((at, asked))
}

async fn reads_its_time(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let reads = Reads {
        ctx: ctx.clone(),
        all: Mutex::default(),
    };
    reads.note("begin")?;
    let twice = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(2));
    let (early, late) = (seconds(3), seconds(1));
    match input[0].as_str().unwrap() {
        "retry" => {
            let args = json!(["fail once"]);
            ctx.activity_with_options("work", twice, args).await?;
        }
        "heartbeat" => drop(ctx.activity("work", json!(["with heartbeats"])).await?),
        "update" => ctx.sleep(seconds(4)).await?,
        "cancelled loser" => {
            let race = ctx.select(vec![work("at once"), timer(3600)]).await?;
            reads.note("decided")?;
            race.handles[1].cancel().await?;
            reads.note("cancelled")?;
            assert!(race.handles[1].await_result().await.is_err());
        }
        "deadline" => {
            let end = ctx.replay_now()?.as_second() + 5;
            while ctx.replay_now()?.as_second() < end {
                let args = json!(["fail once"]);
                let call = ctx.activity_with_options("work", twice.clone(), args);
                call.await?;
                reads.note("tried")?;
            }
        }
        "activity" => {
            let step = || ctx.activity("work", json!(["at once"]));
            reads.beside(step(), early).await?;
            let slow = ctx.activity("work", json!(["with heartbeats"]));
            reads.beside(slow, late).await?;
        }
        "child" => {
            let options = ChildWorkflowOptions::new(input[1].as_str().unwrap());
            let step = || ctx.start_child_workflow(SUB, options.clone(), json!([]));
            reads.beside(step(), early).await?;
            reads.beside(step(), Duration::from_millis(1)).await?;
        }
        "timer" => {
            reads.beside(ctx.sleep(seconds(1)), early).await?;
            reads.beside(ctx.sleep(seconds(4)), late).await?;
        }
        "condition" => {
            let limit = |count| never().timeout(seconds(count));
            let wait = |count| ctx.wait_condition(limit(count), || Ok(false));
            reads.beside(wait(1), early).await?;
            reads.beside(wait(4), late).await?;
            let is_true = ctx.wait_condition(limit(4), || Ok(true));
            reads.beside(is_true, late).await?;
        }
        "second failure" => {
            let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
            let fails = |how: &str| {
                ParallelOperation::activity_with_options("work", once.clone(), json!([how]))
            };
            let group = vec![fails("fail late"), fails("fail once"), timer(1)];
            let Err(Error::ParallelFailed(failed)) = ctx.parallel(group).await else {
                return Ok(json!("no failure"));
            };
            reads.note("failed")?;
            let failed = json!([failed.member_path, failed.completed.len()]);
            let first = failed.clone();
            let first: Value = ctx.side_effect(move || first)?;
            ctx.sleep(early).await?;
            if first != failed {
                return Ok(json!(format!("{first}, then {failed}")));
            }
        }
        "left group" | "left race" | "left propagating group" | "left cancelled group" => {
            let options = ChildWorkflowOptions::new(input[1].as_str().unwrap());
            let how = input[0].as_str().unwrap().to_owned();
            let left = ctx.cancellation_scope(false, |at| leaves_a_child(at, how, options));
            let (at, asked) = left.await?;
            reads.note("left")?;
            ctx.sleep(early).await?;
            let after = at.activity("work", json!(["at once"])).await;
            assert!(matches!(after, Err(Error::CancellationScopeRequested(_))));
            reads.note("step in the scope")?;
            if asked {
                return Ok(json!("the cancellation was there too early"));
            }
        }
        _ => {
            let group = |count| ctx.parallel(vec![timer(count), work("at once")]);
            reads.beside(group(1), early).await?;
            reads.beside(group(4), late).await?;
        }
    }
    reads.note("after")?;
    ctx.sleep(seconds(1)).await?;
    reads.note("end")?;
    let reads = reads.all.into_inner().unwrap();
    let wrong = |(when, first, now): &(&str, String, String)| {
        (first != now).then(|| format!("{when}: {first}, then {now}"))
    };
    let mut wrong: Vec<String> = reads.iter().filter_map(wrong).collect();
    let back = reads.windows(2).filter(|pair| pair[1].1 < pair[0].1);
    wrong.extend(back.map(|pair| format!("{}: back to {}", pair[1].0, pair[1].1)));
    Ok(json!(wrong))
}

async fn two_scopes(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let inside = |outer: WorkflowContext| async move {
        let around = outer.clone();
        let inner = |at| cleans_up_inside(at, around, input);
        outer.cancellation_scope(false, inner).await
    };
    let stopped = ctx.cancellation_scope(false, inside).await;
    assert!(matches!(stopped, Err(Error::CancellationScopeRequested(_))));
    ctx.activity("work", json!(["after"])).await?;
    Ok(json!(true))
}

async fn cleans_up_inside(at: WorkflowContext, outer: WorkflowContext, input: Value) -> Result<()> {
    let stopped = match input[0].as_str().unwrap() {
        "step" => outer.sleep(HOUR).await,
        _ => outer
            .parallel(vec![timer(3600), timer(3600)])
            .await
            .map(drop),
    };
    let _shield = at.cancellation_shield()?;
    let nobody = ActivityOptions::new().task_queue("nobody");
    let long = ParallelOperation::activity_with_options("work", nobody, json!(["long"]));
    match input[1].as_str().unwrap() {
        "timer" => at.sleep(seconds(1)).await?,
        "activity" => drop(at.activity("work", json!(["release"])).await?),
        "group" => drop(at.parallel(vec![work("release"), timer(1)]).await?),
        "race" => drop(at.select(vec![timer(1), long]).await?),
        _ => drop(at.select(vec![long, timer(1)]).await?),
    }
    stopped
}

type Step = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

fn step(at: &WorkflowContext, kind: &str, queue: &str) -> Step {
    let slow = json!(["with heartbeats"]);
    let abandoned = ActivityOptions::new()
        .cancellation_policy(CancellationPolicy::Abandon)
        .schedule_to_close_timeout(HOUR);
    let child = ChildWorkflowOptions::new(queue);
    let started = |call| at.start(call);
    match kind {
        "activity" => {
            let call = at.start(at.activity("work", slow));
            Box::pin(async { call.await.map(drop) })
        }
        "abandoned activity" => {
            let call = at.start(at.activity_with_options("work", abandoned, slow));
            Box::pin(async { call.await.map(drop) })
        }
        "timer" => Box::pin(at.start(at.sleep(HOUR))),
        "group" => {
            let call = at.start(at.parallel(vec![timer(3600), work("at once")]));
            Box::pin(async { call.await.map(drop) })
        }
        "condition" => {
            let call = at.start(at.wait_condition(never(), || Ok(false)));
            Box::pin(async { call.await.map(drop) })
        }
        "child" => {
            let call = started(at.start_child_workflow(SUB, child, json!(["slow"])));
            Box::pin(async { call.await.map(drop) })
        }
        _ => {
            let child = child.cancellation_policy(CancellationPolicy::Abandon);
            let call = started(at.start_child_workflow(SUB, child, json!([])));
            Box::pin(async { call.await.map(drop) })
        }
    }
}

/// A step that ends by itself after eight seconds, or such a loser of a race.
async fn started_before(
    at: &WorkflowContext,
    kind: &str,
    queue: &str,
) -> Result<Pin<Box<dyn Future<Output = Result<()>> + Send>>> {
    let options = ChildWorkflowOptions::new(queue);
    let later = json!(["later"]);
    Ok(match kind {
        "activity" => {
            let step = at.start(at.activity("work", json!(["for eight seconds"])));
            Box::pin(async { step.await.map(drop) })
        }
        "child" => {
            let step = at.start(at.start_child_workflow(SUB, options, later));
            Box::pin(async { step.await.map(drop) })
        }
        "timer" => Box::pin(at.start(at.sleep(seconds(8)))),
        _ => {
            let child = ParallelOperation::child_workflow(SUB, options, later);
            let race = at.select(vec![child, timer(1)]).await?;
            let loser = race.handles[0].clone();
            Box::pin(async move { loser.await_result().await.map(drop) })
        }
    })
}

/// A timer wins against a shielded scope, which the workflow drops then.
async fn drops_a_shielded_scope(run: &WorkflowContext, at: &WorkflowContext) -> Result<()> {
    let mut timer = run.start(run.sleep(seconds(3)));
    let waits = at.cancellation_scope(true, |at| async move { at.sleep(HOUR).await });
    let mut waits = std::pin::pin!(waits);
    std::future::poll_fn(|cx| {
        assert!(waits.as_mut().poll(cx).is_pending());
        Pin::new(&mut timer).poll(cx)
    })
    .await
}

async fn awaited_in_a_shielded_scope(
    ctx: &WorkflowContext,
    step: impl Future<Output = Result<()>>,
) -> Result<()> {
    let cleanup = ctx.cancellation_scope(true, |at| async move {
        at.sleep(seconds(5)).await?;
        step.await.expect("its own result");
        at.activity("work", json!(["at once"])).await.map(drop)
    });
    cleanup.await
}

async fn goes_on(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let text = |index: usize| input[index].as_str().unwrap().to_owned();
    let (kind, when, queue) = (text(0), text(1), text(2));
    let cancelled = |outcome: Result<()>| {
        let cancelled = matches!(outcome, Err(Error::CancellationScopeRequested(_)));
        assert!(cancelled, "{outcome:?}");
    };
    let slow = || {
        let child = ChildWorkflowOptions::new(&queue)
            .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
        ParallelOperation::child_workflow(SUB, child, json!(["slow"]))
    };
    match kind.as_str() {
        // The scope's cancellation arrives after the loser from outside.
        "loser" => {
            let race = ctx.select(vec![work("with heartbeats"), timer(1)]).await?;
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                race.handles[0].await_result().await?;
                match when.as_str() {
                    "timer" => at.sleep(seconds(1)).await,
                    "activity" => at.activity("work", json!(["at once"])).await.map(drop),
                    _ => at.wait_condition(never(), || Ok(false)).await.map(drop),
                }
            });
            cancelled(scoped.await);
        }
        // The race that the scope left gets its winner after the next race.
        "race" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                at.select(vec![timer(3600), slow()]).await.map(drop)
            });
            cancelled(scoped.await);
            ctx.select(vec![timer(3600), work("at once")]).await?;
            ctx.sleep(seconds(3)).await?;
        }
        // An update names the next step in history. Then a signal ends the condition,
        // and that task delivers the cancellation at the same step.
        "update" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                let shield = at.cancellation_shield()?;
                let signalled = {
                    let at = at.clone();
                    move || Ok(at.signal_count("go")? == 1)
                };
                at.wait_condition(ConditionWaitOptions::new("go", "v1"), signalled)
                    .await?;
                drop(shield);
                at.sleep(HOUR).await
            });
            cancelled(scoped.await);
        }
        // Started steps, and then a scope in the same task.
        "scope" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                let started = step(&at, &when, &queue);
                let inner = at.cancellation_scope(false, |at| async move { at.sleep(HOUR).await });
                drop(started);
                inner.await
            });
            cancelled(scoped.await);
        }
        // The Server cancels from outside, and stops the child that a failed group
        // left. With an inner scope, the child is stopping already.
        "left member" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let group = |at: &WorkflowContext| {
                    let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
                    let args = json!(["fail once"]);
                    let fails = ParallelOperation::activity_with_options("work", once, args);
                    let options = ChildWorkflowOptions::new(&queue);
                    let child = ParallelOperation::child_workflow(SUB, options, json!(["slow"]));
                    at.parallel(vec![child, fails])
                };
                if when == "its scope" {
                    assert!(group(&at).await.is_err());
                } else {
                    let inner = at.cancellation_scope(false, |at| async move {
                        assert!(group(&at).await.is_err());
                        at.current_cancellation_scope().unwrap().cancel(None)?;
                        at.sleep(HOUR).await
                    });
                    cancelled(inner.await);
                }
                at.sleep(HOUR).await
            });
            cancelled(scoped.await);
        }
        // The cleanup of an inner scope leaves a child to the outer one.
        "cleanup" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                let shield = at.cancellation_shield()?;
                let inner = at.cancellation_scope(false, |at| async move {
                    at.current_cancellation_scope().unwrap().cancel(None)?;
                    cancelled(at.sleep(HOUR).await);
                    let _shield = at.cancellation_shield()?;
                    let options = ChildWorkflowOptions::new(&queue);
                    let child = ParallelOperation::child_workflow(SUB, options, json!(["slow"]));
                    if when == "race" {
                        let race = at.select(vec![child, timer(1)]).await?;
                        assert_eq!(race.index, 1);
                        return Ok(());
                    }
                    if when == "race that begins with a timer" {
                        let race = at.select(vec![timer(1), child]).await?;
                        assert_eq!(race.index, 0);
                        return Ok(());
                    }
                    let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
                    let args = json!(["fail once"]);
                    let fails = ParallelOperation::activity_with_options("work", once, args);
                    let failed = at.parallel(vec![child, fails]).await;
                    assert!(
                        matches!(failed, Err(Error::ParallelFailed(_))),
                        "{failed:?}"
                    );
                    Ok(())
                });
                inner.await?;
                drop(shield);
                at.sleep(HOUR).await
            });
            cancelled(scoped.await);
        }
        // The run is cancelled while the children of an inner scope still stop, and the
        // workflow leaves the scope around it with that.
        "stopping child" => {
            let root = ctx.clone();
            let scoped = ctx.cancellation_scope(false, |outer| async move {
                let inner = outer.cancellation_scope(false, |at| async move {
                    let options = ChildWorkflowOptions::new(&queue);
                    let child = || {
                        let args = json!(["very slow"]);
                        at.start(at.start_child_workflow(SUB, options.clone(), args))
                    };
                    let (child, _other) = (child(), child());
                    at.current_cancellation_scope().unwrap().cancel(None)?;
                    child.await.map(drop)
                });
                cancelled(inner.await);
                root.sleep(HOUR).await
            });
            assert!(scoped.await.is_err());
            assert!(ctx.is_cancellation_requested()?);
            let _shield = ctx.cancellation_shield()?;
            ctx.sleep(seconds(1)).await?;
            ctx.activity("work", json!(["at once"])).await?;
            return Ok(json!(true));
        }
        // The workflow cancels a scope in a shield and asks for that before it awaits a step.
        "asks before it awaits" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let started = at.start(at.activity("work", json!(["until it is cancelled"])));
                {
                    let _shield = at.cancellation_shield()?;
                    at.sleep(seconds(1)).await?;
                    at.current_cancellation_scope().unwrap().cancel(None)?;
                    at.sleep(seconds(1)).await?;
                }
                // No replay knows of the cancellation here yet.
                let before = at.is_cancellation_requested()?;
                assert!(!at.side_effect(|| before)? && !before);
                at.throw_if_cancellation_requested().unwrap();
                let stopped = started.await.map(drop);
                assert!(at.is_cancellation_requested()?);
                stopped
            });
            cancelled(scoped.await);
        }
        // The start takes the cancellation, but the workflow gets it only at the await. Until
        // then it isn't cancelled, and a side effect between the two runs once.
        "records after a start" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                {
                    let _shield = at.cancellation_shield()?;
                    at.sleep(seconds(1)).await?;
                    at.current_cancellation_scope().unwrap().cancel(None)?;
                    at.sleep(seconds(1)).await?;
                }
                let started = at.start(at.activity("work", json!(["at once"])));
                let asked = at.is_cancellation_requested()?;
                assert!(!at.side_effect(|| asked)? && !asked);
                started.await.map(drop)
            });
            cancelled(scoped.await);
        }
        // The run is cancelled in a shield. Then the workflow awaits a step that it started
        // before. The cancellation arrives there, also if the step has ended since.
        "stopping after a start" => {
            let child = |how: &str| {
                let options = ChildWorkflowOptions::new(&queue)
                    .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
                ctx.start_child_workflow(SUB, options, json!([how]))
            };
            let work = |how: &str| ctx.activity("work", json!([how]));
            match when.as_str() {
                "open activity" => awaited_late(&ctx, work("until it is cancelled")).await,
                "open timer" => awaited_late(&ctx, ctx.sleep(HOUR)).await,
                "open child" => awaited_late(&ctx, child("slow")).await,
                "ended activity" => awaited_late(&ctx, work("for eight seconds")).await,
                "failed activity" => {
                    let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
                    let fails = ctx.activity_with_options(
                        "work",
                        once,
                        json!(["fail after eight seconds"]),
                    );
                    awaited_late(&ctx, fails).await
                }
                "ended timer" => awaited_late(&ctx, ctx.sleep(seconds(8))).await,
                "ended child" => awaited_late(&ctx, child("later")).await,
                // It ended before the request, so the next step gets the cancellation.
                _ => {
                    let started = ctx.start(work("at once"));
                    ctx.sleep(HOUR).await.unwrap_err();
                    let _shield = ctx.cancellation_shield()?;
                    started.await.map(drop)
                }
            }?;
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("work", json!(["at once"])).await?;
            return Ok(json!(true));
        }
        // The run is cancelled in a shield. Then the workflow awaits a step of the run in a
        // scope that it has cancelled itself. The run's cancellation comes first.
        "stopping loser" => {
            let options = ChildWorkflowOptions::new(&queue);
            let child = ParallelOperation::child_workflow(SUB, options, json!(["very slow"]));
            let race = ctx.select(vec![child, timer(1)]).await?;
            if when == "in a shield" {
                let _shield = ctx.cancellation_shield()?;
                ctx.sleep(seconds(4)).await?;
            } else {
                let held = |at: WorkflowContext| async move { at.sleep(seconds(4)).await };
                ctx.cancellation_scope(true, held).await?;
            }
            let loser = &race.handles[0];
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                loser.await_result().await.map(drop)
            });
            let first = scoped.await;
            assert!(
                first.as_ref().is_err_and(Error::is_cancellation),
                "{first:?}"
            );
            assert!(ctx.is_cancellation_requested()?);
            let _shield = ctx.cancellation_shield()?;
            let later = loser.await_result().await;
            assert!(
                later.as_ref().is_err_and(Error::is_cancellation),
                "{later:?}"
            );
            ctx.activity("work", json!(["at once"])).await?;
            return Ok(json!(true));
        }
        // The run is cancelled while the workflow is in a scope that is shielded from it.
        // A step from before gives its own result there, and the cancellation comes after it.
        "stopping after a shielded scope" => {
            let step = started_before(&ctx, &when, &queue).await?;
            awaited_in_a_shielded_scope(&ctx, step).await?;
            let stopped = ctx.sleep(HOUR).await;
            let of_the_run = matches!(stopped, Err(Error::CooperativeCancellationRequested(_)));
            assert!(of_the_run, "{stopped:?}");
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("work", json!(["at once"])).await?;
            return Ok(json!(true));
        }
        // The workflow drops a shielded scope before its body returns. So the scope
        // holds nothing back any more, neither the run's cancellation nor a scope's.
        "stopping after a dropped scope" => {
            let step = ctx.start(ctx.activity("work", json!(["until it is cancelled"])));
            drops_a_shielded_scope(&ctx, &ctx).await?;
            assert!(step.await.is_err_and(|error| error.is_cancellation()));
            let _shield = ctx.cancellation_shield()?;
            ctx.activity("work", json!(["at once"])).await?;
            return Ok(json!(true));
        }
        "cancelled with a dropped scope" => {
            let run = &ctx;
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let step = at.start(at.activity("work", json!(["until it is cancelled"])));
                drops_a_shielded_scope(run, &at).await?;
                // An update has cancelled the scope, so the step stops during this wait.
                run.sleep(seconds(4)).await?;
                step.await.map(drop)
            });
            cancelled(scoped.await);
        }
        // The same with the cancellation of a scope around it.
        "cancelled around a shielded scope" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let step = started_before(&at, &when, &queue).await?;
                at.current_cancellation_scope().unwrap().cancel(None)?;
                awaited_in_a_shielded_scope(&at, step).await?;
                at.sleep(HOUR).await
            });
            cancelled(scoped.await);
        }
        // The cleanup awaits the loser of the scope's race, in its shield.
        "loser in a cleanup" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let options = ChildWorkflowOptions::new(&queue);
                let child = ParallelOperation::child_workflow(SUB, options, json!(["slow"]));
                let members = match when.as_str() {
                    "timer" => vec![timer(3600), work("at once")],
                    _ => vec![child, timer(1)],
                };
                let race = at.select(members).await?;
                at.current_cancellation_scope().unwrap().cancel(None)?;
                cancelled(at.sleep(HOUR).await);
                let _shield = at.cancellation_shield()?;
                at.activity("work", json!(["at once"])).await?;
                cancelled(race.handles[0].await_result().await.map(drop));
                Ok(())
            });
            scoped.await?;
        }
        // A timer of the cleanup is awaited when the workflow has left the scope.
        "kept timer" => {
            let beside = when == "beside a step";
            let kept: Step = ctx
                .cancellation_scope(false, |at| async move {
                    at.current_cancellation_scope().unwrap().cancel(None)?;
                    cancelled(at.sleep(HOUR).await);
                    let _shield = at.cancellation_shield()?;
                    if when == "started" {
                        return Ok(Box::pin(at.start(at.sleep(seconds(2)))) as Step);
                    }
                    let long = if beside { 3600 } else { 2 };
                    let race = at.select(vec![timer(long), work("at once")]).await?;
                    let call = race.handles[0].await_result();
                    Ok(Box::pin(async { call.await.map(drop) }) as Step)
                })
                .await?;
            let kept = async {
                // The run ends while the timer is still open.
                if beside {
                    tokio::select! {
                        biased;
                        ended = kept => ended,
                        ended = ctx.activity("work", json!(["at once"])) => ended.map(drop),
                    }
                } else {
                    kept.await
                }
            };
            // Another step for another outcome, so that a replay sees it.
            match kept.await {
                Ok(()) => drop(ctx.activity("work", json!(["at once"])).await?),
                Err(_) => ctx.sleep(seconds(3)).await?,
            }
        }
        // A group that ended before the cancellation keeps its own result.
        "ended group" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let group = at.start(at.parallel(vec![timer(1), work("at once")]));
                at.sleep(seconds(4)).await?;
                at.current_cancellation_scope().unwrap().cancel(None)?;
                cancelled(at.sleep(HOUR).await);
                Ok(Box::pin(async { group.await.map(drop) }) as Step)
            });
            scoped.await?.await?;
        }
        // The step has ended by the time the Server would stop it.
        "ends first" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                if when == "activity" {
                    let call = at.start(at.activity("work", json!(["at once"])));
                    return call.await.map(drop);
                }
                let options = ChildWorkflowOptions::new(&queue);
                let call = at.start(at.start_child_workflow(SUB, options, json!([])));
                call.await.map(drop)
            });
            cancelled(scoped.await);
        }
        // A group that failed has cancelled its condition before the scope is.
        "failed group" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let once = ActivityOptions::new().retry_policy(ActivityRetryPolicy::new(1));
                let args = json!(["fail once"]);
                let fails = ParallelOperation::activity_with_options("work", once, args);
                let failed = at.parallel_cancel_remaining(vec![fails, condition()]).await;
                assert!(failed.is_err());
                at.current_cancellation_scope().unwrap().cancel(None)?;
                at.sleep(seconds(1)).await
            });
            cancelled(scoped.await);
        }
        // The Server cancels from outside, and waits for the first of two children.
        "two children" => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                let child = || {
                    let options = ChildWorkflowOptions::new(&queue)
                        .cancellation_policy(CancellationPolicy::WaitCancellationCompleted);
                    at.start(at.start_child_workflow(SUB, options, json!(["slow"])))
                };
                let (first, second) = (child(), child());
                at.sleep(Duration::from_millis(1)).await?;
                let stopped = first.await.map(drop);
                drop(second);
                stopped
            });
            cancelled(scoped.await);
        }
        _ => {
            let scoped = ctx.cancellation_scope(false, |at| async move {
                at.current_cancellation_scope().unwrap().cancel(None)?;
                let shield = at.cancellation_shield()?;
                let started = step(&at, &kind, &queue);
                drop(shield);
                cancelled(at.activity("work", json!(["at once"])).await.map(drop));
                Ok(started)
            });
            let started = scoped.await?;
            if when == "later" {
                ctx.sleep(seconds(4)).await?;
            }
            cancelled(started.await);
            ctx.sleep(seconds(4)).await?;
        }
    }
    ctx.activity("work", json!(["at once"])).await?;
    Ok(json!(true))
}

async fn does_as_told(ctx: ActivityContext, how: Value) -> Result<Value> {
    if how[0] == "for eight seconds" || how[0] == "fail after eight seconds" {
        tokio::time::sleep(seconds(8)).await;
    }
    if how[0] == "fail after eight seconds" {
        return Err(Error::WorkerLoop("late".into()));
    }
    if how[0] == "until it is cancelled" {
        // The heartbeat fails then.
        loop {
            ctx.heartbeat(json!([])).await?;
            tokio::time::sleep(seconds(1)).await;
        }
    }
    if how[0] == "with heartbeats" {
        for _ in 0..3 {
            ctx.heartbeat(json!([])).await?;
            tokio::time::sleep(seconds(1)).await;
        }
    }
    if how[0] == "fail late" {
        tokio::time::sleep(seconds(2)).await;
        return Err(Error::WorkerLoop("late".into()));
    }
    if how[0] == "fail once" && ctx.attempt_number == 1 {
        return Err(Error::WorkerLoop("once".into()));
    }
    Ok(Value::Null)
}

pub fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue);
    worker.register_workflow(STEP_AGAIN, steps_again);
    worker.register_workflow(TIME, reads_its_time);
    worker.register_update(TIME, "ask", |_, _: Value| async { Ok(Value::Null) });
    worker.register_workflow(TWO_SCOPES, two_scopes);
    worker.register_workflow(LEFT, goes_on);
    worker.register_update(LEFT, "note", |_, _: Value| async { Ok(Value::Null) });
    worker
        .declare_workflow_signal::<Vec<Value>>(LEFT, "go")
        .unwrap();
    for workflow in [TWO_SCOPES, LEFT] {
        worker.register_update(workflow, "ask", |ctx, _: Value| async move {
            let events = ctx.history_events().iter();
            for opened in events.filter(|event| event.event_type == "CancellationScopeOpened") {
                if opened.payload["shield_parent"] == true {
                    continue;
                }
                let scope = opened.payload["scope_id"].as_str().unwrap();
                ctx.request_scope_cancellation(scope, None)?;
            }
            Ok(Value::Null)
        });
    }
    worker.register_workflow(NESTED, nested_cancellations);
    worker.register_update(NESTED, "cancel", |ctx, scopes: Value| async move {
        let events = ctx.history_events().iter();
        let opened = events.filter(|event| event.event_type == "CancellationScopeOpened");
        let opened: Vec<_> = opened.collect();
        for scope in scopes.as_array().unwrap() {
            let scope = &opened[scope.as_u64().unwrap() as usize].payload["scope_id"];
            ctx.request_scope_cancellation(scope.as_str().unwrap(), None)?;
        }
        Ok(Value::Null)
    });
    worker.register_workflow(SUB, |ctx, input: Value| async move {
        if input[0] == "slow" || input[0] == "very slow" {
            let stopped = ctx.sleep(HOUR).await;
            let _shield = ctx.cancellation_shield()?;
            let long = if input[0] == "slow" { 1 } else { 5 };
            ctx.sleep(seconds(long)).await?;
            stopped?;
        }
        let long = if input[0] == "later" { 8 } else { 1 };
        ctx.sleep(seconds(long)).await?;
        Ok(Value::Null)
    });
    worker.register_activity("work", does_as_told);
    worker
}

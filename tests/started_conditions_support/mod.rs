//! A workflow that makes a condition true after its wait has opened.
use durable_workflow::{
    json, ConditionWaitOptions, Error, ParallelOperation, Result, Value, Worker, WorkflowContext,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

pub const WORKFLOW_TYPE: &str = "started-condition";
const LIMIT: Duration = Duration::from_secs(3);

/// What the workflow does before it makes the condition true, and the result.
pub const FORMS: [(&str, &str); 16] = [
    ("nothing", "Satisfied"),
    ("local", "Satisfied"),
    ("activity", "Satisfied"),
    ("timer", "Satisfied"),
    ("signal", "Satisfied"),
    ("other condition", "Satisfied"),
    ("local, limit", "Satisfied"),
    ("activity, limit", "Satisfied"),
    // The limit passes after that, and before the workflow awaits the condition.
    ("local, limit, then timer", "Satisfied"),
    ("nothing, limit, then local", "Satisfied"),
    ("timer, limit, never true", "TimedOut"),
    ("local, fails", "the condition failed"),
    ("local, group", "both"),
    ("timer, group", "both"),
    ("local, race", "member 0"),
    ("timer, race", "member 0"),
];

fn condition(
    form: &str,
    flag: &Arc<AtomicBool>,
) -> (
    ConditionWaitOptions,
    impl Fn() -> Result<bool> + Send + 'static,
) {
    let options = ConditionWaitOptions::new("ready", "v1");
    let options = match form.contains("limit") {
        true => options.timeout(LIMIT),
        false => options,
    };
    let (flag, fails) = (flag.clone(), form.contains("fails"));
    let ready = move || match flag.load(Ordering::SeqCst) {
        true if fails => Err(Error::WorkerLoop("the condition failed".into())),
        ready => Ok(ready),
    };
    (options, ready)
}

async fn before(ctx: &WorkflowContext, form: &str) -> Result<()> {
    match form.split(',').next().unwrap() {
        "local" => drop(ctx.local_activity("step", json!([])).await?),
        "activity" => drop(ctx.activity("step", json!([])).await?),
        "timer" => ctx.sleep(Duration::from_secs(1)).await?,
        "signal" => drop(ctx.wait_signal("go").await?),
        "other condition" => {
            let other = Arc::new(AtomicBool::new(false));
            let (options, ready) = condition(form, &other);
            let other_wait = ctx.start(ctx.wait_condition(options, ready));
            other.store(true, Ordering::SeqCst);
            other_wait.await?;
        }
        _ => {}
    }
    Ok(())
}

async fn started(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let form = input[0].as_str().unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    let member = || {
        let (options, ready) = condition(form, &flag);
        ParallelOperation::condition(options, ready)
    };
    let activity = || ParallelOperation::activity("step", json!([]));
    let set = || flag.store(true, Ordering::SeqCst);
    if form.ends_with("group") {
        let group = ctx.start(ctx.parallel(vec![member(), activity()]));
        before(&ctx, form).await?;
        set();
        assert_eq!(group.await?.len(), 2);
        return Ok(json!("both"));
    }
    if form.contains("race") {
        let day = ParallelOperation::timer(Duration::from_secs(86_400));
        let race = ctx.start(ctx.select(vec![member(), day]));
        before(&ctx, form).await?;
        set();
        return Ok(json!(format!("member {}", race.await?.index)));
    }
    let (options, ready) = condition(form, &flag);
    let wait = ctx.start(ctx.wait_condition(options, ready));
    before(&ctx, form).await?;
    if !form.ends_with("never true") {
        set();
    }
    match form.split_once("then ").map(|(_, step)| step) {
        Some("timer") => ctx.sleep(2 * LIMIT).await?,
        Some("local") => drop(ctx.local_activity("slow step", json!([])).await?),
        _ => {}
    }
    match wait.await {
        Ok(result) => Ok(json!(format!("{result:?}"))),
        Err(Error::WorkerLoop(said)) => Ok(json!(said)),
        Err(error) => Err(error),
    }
}

/// The scope is cancelled before the condition becomes true, so the workflow
/// gets the cancellation.
async fn in_a_cancelled_scope(ctx: WorkflowContext, _: Value) -> Result<Value> {
    let scope = ctx
        .cancellation_scope(false, |scope| async move {
            Ok(scope.current_cancellation_scope().unwrap())
        })
        .await?;
    let flag = Arc::new(AtomicBool::new(false));
    let (options, ready) = condition("", &flag);
    let wait = ctx.start(scope.context().wait_condition(options, ready));
    ctx.activity("step", json!([])).await?;
    scope.cancel(None)?;
    flag.store(true, Ordering::SeqCst);
    let ended = wait.await.unwrap_err();
    Ok(json!(ended.is_cancellation()))
}

pub fn register(worker: &mut Worker) {
    worker.register_workflow(WORKFLOW_TYPE, started);
    worker
        .declare_workflow_signal::<Vec<Value>>(WORKFLOW_TYPE, "go")
        .unwrap();
    worker.register_workflow("in-a-cancelled-scope", in_a_cancelled_scope);
    worker.register_activity("step", |_, _| async { Ok(json!("done")) });
    worker.register_activity("slow step", |_, _| async {
        tokio::time::sleep(LIMIT + Duration::from_secs(1)).await;
        Ok(json!("done"))
    });
}

use super::*;
use std::{fmt::Debug, str::FromStr, time::SystemTime};

/// Both SDK timestamp types have UTC RFC 3339 Debug output. Pad or truncate
/// the fraction without losing the :60 spelling from the 4.x control.
pub(super) fn format_micros(time: impl Debug) -> String {
    let text = format!("{time:?}");
    let utc = text.strip_suffix('Z').expect("UTC timestamp");
    let (whole, fraction) = utc.split_once('.').unwrap_or((utc, ""));
    let fraction = &fraction[..fraction.len().min(6)];
    format!("{whole}.{fraction:0<6}Z")
}

fn elapsed_nanos(start: impl TryInto<SystemTime>, end: impl TryInto<SystemTime>) -> i128 {
    let start = start
        .try_into()
        .ok()
        .expect("start timestamp fits SystemTime");
    let end = end.try_into().ok().expect("end timestamp fits SystemTime");
    match end.duration_since(start) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    }
}

pub(super) fn instant(value: &Value) -> Option<SystemTime> {
    // Infer the parser's timestamp type from the SDK used for this control.
    fn parse<T: FromStr + TryInto<SystemTime>>(
        _: fn(&WorkflowContext) -> Result<T, Error>,
        text: &str,
    ) -> Option<SystemTime> {
        text.parse::<T>().ok()?.try_into().ok()
    }
    parse(WorkflowContext::replay_now, value.as_str()?)
}

// The same official consumer must compile against the pre-accessor SDK.
// Inherent methods win over this explicit unavailable baseline shim.
trait LegacyReplayClock {
    fn replay_now(&self) -> Result<SystemTime, Error>;
}
impl LegacyReplayClock for WorkflowContext {
    fn replay_now(&self) -> Result<SystemTime, Error> {
        Err(Error::WorkerLoop(
            "baseline SDK has no replay_now accessor".into(),
        ))
    }
}

pub(super) fn register(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        assert!(LegacyReplayClock::replay_now(&ctx).is_err());
        let start = ctx.replay_now().ok();
        ctx.sleep(Duration::from_secs(1)).await?;
        let timer = ctx.replay_now().ok();
        let result = ctx.activity("clock-activity", json!([])).await?;
        let activity = ctx.replay_now().ok();
        Ok(json!({
            "start":start.map(format_micros),
            "timer":timer.map(format_micros),
            "activity":activity.map(format_micros),
            "unchanged_prefix":activity.is_some() && activity==ctx.replay_now().ok(),
            "elapsed_seconds":start.zip(activity).map(|(start,end)| elapsed_nanos(start, end) / 1_000_000_000),
            "result":result,
        }))
    });
}

/// Ordinary entry from the task's `replay_clock` carrier (.github#215).
pub(super) fn register_entry(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let entry = ctx.replay_now().ok();
        let repeated = entry.is_some() && entry == ctx.replay_now().ok();
        ctx.sleep(Duration::from_secs(5)).await?;
        let timer = ctx.replay_now().ok();
        Ok(json!({
            "entry":entry.map(format_micros),
            "repeated_entry_reads_equal":repeated,
            "timer":timer.map(format_micros),
            "elapsed_milliseconds":entry.zip(timer).map(|(start,end)| elapsed_nanos(start, end) / 1_000_000),
        }))
    });
}

pub(super) fn register_child(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let entry_unavailable = ctx.replay_now().is_err();
        let child = ctx
            .start_child_workflow(
                "clock-child",
                ChildWorkflowOptions::new("children"),
                json!([]),
            )
            .await?;
        let completed = ctx.replay_now().ok();
        let outcome = ctx
            .start_child_workflow(
                "clock-child",
                ChildWorkflowOptions::new("children"),
                json!([]),
            )
            .await;
        let Err(Error::ChildWorkflowFailed(failure)) = outcome else {
            return Err(Error::WorkerLoop(
                "expected the recorded child failure".into(),
            ));
        };
        let failed = ctx.replay_now().ok();
        Ok(json!({
            "entry_unavailable":entry_unavailable,
            "completed":completed.map(format_micros),
            "failed":failed.map(format_micros),
            "unchanged_prefix":failed.is_some() && failed==ctx.replay_now().ok(),
            "result":child.result,
            "failure_reason":failure.reason,
        }))
    });
}

pub(super) fn register_signal(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let entry_unavailable = ctx.replay_now().is_err();
        let first_arguments = ctx.wait_signal("ready").await?;
        let first_time = ctx.replay_now().ok();
        let second_arguments = ctx.wait_signal("ready").await?;
        let second_time = ctx.replay_now().ok();
        Ok(json!({
            "entry_unavailable":entry_unavailable,
            "first_time":first_time.map(format_micros),
            "second_time":second_time.map(format_micros),
            "unchanged_prefix":second_time.is_some() && second_time==ctx.replay_now().ok(),
            "arguments":[first_arguments,second_arguments],
        }))
    });
}

pub(super) fn register_condition(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let entry_unavailable = ctx.replay_now().is_err();
        let first = ctx
            .wait_condition(
                ConditionWaitOptions::new("ready", "sha256:ready-v1"),
                || Ok(false),
            )
            .await?;
        let first_time = ctx.replay_now().ok();
        let second = ctx
            .wait_condition(
                ConditionWaitOptions::new("ready", "sha256:ready-v1")
                    .timeout(Duration::from_secs(30)),
                || Ok(false),
            )
            .await?;
        let second_time = ctx.replay_now().ok();
        Ok(json!({
            "entry_unavailable":entry_unavailable,
            "results":[format!("{first:?}"),format!("{second:?}")],
            "first_time":first_time.map(format_micros),
            "second_time":second_time.map(format_micros),
            "unchanged_prefix":second_time.is_some() && second_time==ctx.replay_now().ok(),
        }))
    });
}

pub(super) fn register_parallel_activity(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let operations = || {
            vec![
                ParallelOperation::activity("clock-a", json!([])),
                ParallelOperation::activity("clock-b", json!([])),
            ]
        };
        let entry_unavailable = ctx.replay_now().is_err();
        ctx.parallel(operations()).await?;
        let success = ctx.replay_now().ok();
        let Err(Error::ParallelFailed(failure)) = ctx.parallel(operations()).await else {
            return Err(Error::WorkerLoop(
                "expected recorded parallel failure".into(),
            ));
        };
        let failed = ctx.replay_now().ok();
        Ok(json!({
            "entry_unavailable":entry_unavailable,
            "success_time":success.map(format_micros),
            "failure_time":failed.map(format_micros),
            "failure_member":failure.member_path,
            "unchanged_prefix":failed.is_some() && failed==ctx.replay_now().ok(),
        }))
    });
}

pub(super) fn register_condition_timeout(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let entry_unavailable = ctx.replay_now().is_err();
        let result = ctx
            .wait_condition(
                ConditionWaitOptions::new("ready", "sha256:ready-v1")
                    .timeout(Duration::from_secs(30)),
                || Ok(false),
            )
            .await?;
        let time = ctx.replay_now().ok();
        Ok(json!({
            "entry_unavailable":entry_unavailable,
            "result":format!("{result:?}"),
            "time":time.map(format_micros),
            "unchanged_prefix":time.is_some() && time==ctx.replay_now().ok(),
        }))
    });
}

pub(super) fn register_parallel_timer(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let entry_unavailable=ctx.replay_now().is_err();
        let values=ctx.parallel(vec![ParallelOperation::timer(Duration::from_secs(1)),ParallelOperation::timer(Duration::from_secs(1))]).await?;
        let time=ctx.replay_now().ok();
        Ok(json!({"entry_unavailable":entry_unavailable,"members":values.len(),"time":time.map(format_micros),"unchanged_prefix":time.is_some() && time==ctx.replay_now().ok()}))
    });
}

pub(super) fn register_parallel_mixed(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let values = ctx
            .parallel(vec![
                ParallelOperation::activity("clock-a", json!([])),
                ParallelOperation::timer(Duration::from_secs(1)),
            ])
            .await?;
        let time = ctx.replay_now().ok();
        Ok(json!({
            "members": values.len(),
            "time": time.map(format_micros),
            "unchanged_prefix": time.is_some() && time == ctx.replay_now().ok(),
        }))
    });
}

pub(super) fn register_selection(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let selection = ctx
            .select_keyed(vec![
                (
                    "first",
                    ParallelOperation::activity("golden.activity-one", json!([])),
                ),
                (
                    "second",
                    ParallelOperation::activity("golden.activity-two", json!([])),
                ),
            ])
            .await?;
        let time = ctx.replay_now().ok();
        let unchanged_prefix = time.is_some() && time == ctx.replay_now().ok();
        Ok(json!({
            "winner": selection.key,
            "time": time.map(format_micros),
            "unchanged_prefix": unchanged_prefix,
        }))
    });
}

pub(super) fn register_parallel_child(worker: &mut Worker, workflow_type: &str) {
    worker.register_workflow(workflow_type, |ctx, _| async move {
        let operations = || {
            vec![
                ParallelOperation::child_workflow(
                    "clock-child",
                    ChildWorkflowOptions::new("children"),
                    json!([]),
                ),
                ParallelOperation::child_workflow(
                    "clock-child",
                    ChildWorkflowOptions::new("children"),
                    json!([]),
                ),
            ]
        };
        let entry_unavailable = ctx.replay_now().is_err();
        ctx.parallel(operations()).await?;
        let success = ctx.replay_now().ok();
        let Err(Error::ParallelFailed(failure)) = ctx.parallel(operations()).await else {
            return Err(Error::WorkerLoop(
                "expected recorded child-group failure".into(),
            ));
        };
        let failed = ctx.replay_now().ok();
        Ok(json!({
            "entry_unavailable":entry_unavailable,
            "success_time":success.map(format_micros),
            "failure_time":failed.map(format_micros),
            "failure_member":failure.member_path,
            "unchanged_prefix":failed.is_some() && failed==ctx.replay_now().ok(),
        }))
    });
}

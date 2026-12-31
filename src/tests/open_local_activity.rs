//! Steps that are started in a shield or before a local activity, and are still open.

use super::*;
use crate::local_activity::WorkflowTurn;

fn kinds(decision: &WorkflowTaskDecision) -> Vec<&str> {
    let types = decision.commands.iter();
    types.map(|one| one["type"].as_str().unwrap()).collect()
}

/// A workflow can end before a local activity that it only started. The worker
/// still runs it, and ends the run with its result in history.
#[tokio::test]
async fn a_started_local_activity_runs_before_the_workflow_ends() {
    for fails in [false, true] {
        let (_server, mut worker, task) = local_activity::setup("slow");
        worker.register_workflow("local.workflow", move |ctx, _| async move {
            let _local = ctx.start(ctx.local_activity("near", json!([])));
            let options =
                ChildWorkflowOptions::new("q").parent_close_policy(ParentClosePolicy::Abandon);
            let _child = ctx.start(ctx.start_child_workflow("kid", options, json!([])));
            if fails {
                return Err(Error::WorkerLoop("no".into()));
            }
            Ok(json!("done"))
        });
        let ran = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&ran);
        worker.register_activity("near", move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!("near")) }
        });
        let turn = worker
            .execute_workflow_turn(task, None, None)
            .await
            .unwrap();
        let WorkflowTurn::Decided(decision) = turn else {
            panic!("the end was dropped");
        };
        let end = if fails {
            "fail_workflow"
        } else {
            "complete_workflow"
        };
        assert_eq!(
            kinds(&decision),
            ["record_local_activity", "start_child_workflow", end]
        );
        assert_eq!(decision.commands[0]["outcome"], "completed");
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }
}

/// The run was cancelled in a shield, which then starts a timer and runs a
/// local activity. The timer takes the cancellation, but only in the next task:
/// what the local activity did goes into history first.
#[tokio::test]
async fn a_local_activity_that_ran_is_recorded_before_the_delivery() {
    let events = started_steps::recorded("child-timer-out-late");
    let end = events
        .iter()
        .position(|event| event["type"] == "ChildWorkflowScheduled")
        .unwrap();
    let (cancelled, asked) = started_steps::task("child-timer-out-late", &events[..end]);
    let (_server, mut worker, mut task) = local_activity::setup("slow");
    (task.history_events, task.run_id) = (cancelled.history_events, cancelled.run_id);
    task.workflow_id = cancelled.workflow_id;
    worker.register_workflow("local.workflow", |ctx, _| async move {
        let shield = ctx.cancellation_shield()?;
        ctx.activity("nap", json!([])).await?;
        let timer = ctx.start(ctx.sleep(Duration::from_secs(600)));
        ctx.local_activity("near", json!([])).await?;
        drop(shield);
        timer.await?;
        Ok(json!("never"))
    });
    worker.register_activity("near", |_, _| async { Ok(json!("near")) });
    let turn = worker
        .execute_workflow_turn(task.clone(), asked.as_ref(), None)
        .await
        .unwrap();
    let WorkflowTurn::Record(prefix) = turn else {
        panic!("the timer was not recorded before the activity");
    };
    assert_eq!(prefix.commands().len(), 1);
    assert_eq!(prefix.commands()[0]["type"], "start_timer");
    let timer = json!({"sequence": prefix.start, "timer_id": "timer", "delay_seconds": 600});
    task.history_events
        .push(history_event("TimerScheduled", timer));
    let turn = worker
        .execute_workflow_turn(task, asked.as_ref(), None)
        .await
        .unwrap();
    let WorkflowTurn::Decided(decision) = turn else {
        panic!("the outcome was dropped");
    };
    assert_eq!(kinds(&decision), ["record_local_activity"]);
    assert_eq!(decision.commands[0]["outcome"], "completed");
}

/// A step that a shield starts really starts, though the run is cancelled. The
/// cancellation arrives where the workflow awaits the step after the shield, and
/// so it does on replay.
#[test]
fn a_step_from_a_shield_takes_the_cancellation_when_it_is_awaited() {
    let name = "child-timer-out-late";
    let mut events = started_steps::recorded(name);
    let at = |kind: &str| events.iter().position(|event| event["type"] == kind);
    let started = at("ChildWorkflowScheduled").unwrap();
    let delivered = at("CooperativeCancellationDelivered").unwrap();
    events[delivered]["payload"]["sequence"] = json!(2);
    events[delivered]["payload"]["call_kind"] = json!("child");
    let decide = |end: usize| {
        let (mut task, asked) = started_steps::task(name, &events[..end]);
        task.workflow_type = "shielded".into();
        let mut worker = Worker::new(Client::new("http://127.0.0.1:9").unwrap(), "begun");
        worker.register_workflow("shielded", |ctx, _| async move {
            let shield = ctx.cancellation_shield()?;
            ctx.activity("nap", json!([])).await?;
            let options = ChildWorkflowOptions::new("begun")
                .cancellation_policy(CancellationPolicy::TryCancel);
            let child = ctx.start(ctx.start_child_workflow("kid", options, json!([])));
            drop(shield);
            let ended = child.await;
            assert!(matches!(
                ended,
                Err(Error::CooperativeCancellationRequested(_))
            ));
            ctx.activity("after", json!(["run"])).await?;
            Ok(json!("done"))
        });
        worker
            .execute_workflow_task_decision_with_cancellation(task, asked.as_ref())
            .unwrap()
    };
    assert_eq!(kinds(&decide(started)), ["start_child_workflow"]);
    let decision = decide(delivered);
    assert!(decision.commands.is_empty());
    assert_eq!(decision.cancellation_delivery.unwrap().sequence, 2);
    assert_eq!(kinds(&decide(delivered + 1)), ["schedule_activity"]);
}

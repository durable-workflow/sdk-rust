//! A replay needs little more memory than the history and the value that the
//! workflow reads.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use durable_workflow::testing::WorkflowEnvironment;

use super::*;

pub(super) const WORKFLOW_TYPE: &str = "corpus.many-results";

/// Tracks how much memory each thread holds, and the most that it has held.
struct CountingAllocator;

thread_local! {
    static HELD: Cell<isize> = const { Cell::new(0) };
    static MOST: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    let _ = HELD.try_with(|held| {
        held.set(held.get() + bytes);
        let _ = MOST.try_with(|most| most.set(most.get().max(held.get())));
    });
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

/// How many values a run records.
const VALUES: usize = 20;

/// A value that takes ten times the memory of its payload.
fn large() -> Value {
    (0..2_000)
        .map(|id| json!({"id": id, "name": "customer", "tags": ["a", "b"], "score": 0.5}))
        .collect()
}

fn rows(value: &Value) -> usize {
    value.as_array().map_or(0, Vec::len)
}

async fn activities(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    let mut read = 0;
    for _ in 0..VALUES {
        read += rows(&ctx.activity("large", json!([])).await?);
    }
    Ok(json!(read))
}

async fn local_activities(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    let mut read = 0;
    for _ in 0..VALUES {
        read += rows(&ctx.local_activity("large", json!([])).await?);
    }
    Ok(json!(read))
}

async fn children(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    let mut read = 0;
    for _ in 0..VALUES {
        let child =
            ctx.start_child_workflow("large", ChildWorkflowOptions::new("children"), json!([]));
        read += rows(&child.await?.result);
    }
    Ok(json!(read))
}

async fn side_effects(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    let mut read = 0;
    for _ in 0..VALUES {
        read += rows(&ctx.side_effect(large)?);
    }
    Ok(json!(read))
}

async fn signals(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    let mut read = 0;
    for _ in 0..VALUES {
        read += rows(&ctx.wait_signal("large").await?[0]);
    }
    Ok(json!(read))
}

/// The group stays open, so the workflow reads none of its results.
async fn open_group(ctx: WorkflowContext, _: Value) -> durable_workflow::Result<Value> {
    let mut members: Vec<_> = (0..VALUES)
        .map(|_| ParallelOperation::activity("large", json!([])))
        .collect();
    members.push(ParallelOperation::activity("never", json!([])));
    ctx.parallel(members).await?;
    Ok(Value::Null)
}

fn environment() -> WorkflowEnvironment {
    let mut environment = WorkflowEnvironment::new().expect("environment");
    environment.register_workflow("activities", activities);
    environment.register_workflow("local activities", local_activities);
    environment.register_workflow("children", children);
    environment.register_workflow("side effects", side_effects);
    environment.register_workflow("signals", signals);
    environment.register_workflow("open group", open_group);
    environment.register_activity("large", |_, _| async { Ok(large()) });
    environment.activity_never_finishes("never");
    environment.mock_child_workflow("large", |_| async { Ok(large()) });
    environment
}

fn record(workflow: &str) -> WorkflowHistory {
    let mut environment = environment();
    if workflow == "signals" {
        for _ in 0..VALUES {
            environment
                .signal("large", json!([large()]))
                .expect("signal");
        }
    }
    let run = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(environment.run_workflow(workflow, ()));
    if workflow != "open group" {
        assert_eq!(run.expect("run"), json!(2_000 * VALUES), "{workflow}");
    }
    environment.last_history().expect("history").clone()
}

/// The memory that `work` holds in the end and that it holds at most.
fn memory<T>(work: impl FnOnce() -> T) -> (T, isize, isize) {
    let before = HELD.get();
    MOST.set(before);
    let result = work();
    (result, HELD.get() - before, MOST.get() - before)
}

/// The runs whose replay holds values that the workflow doesn't read then.
pub(super) fn execute(fixture: &Value) -> Result<Value, String> {
    // The memory is counted by thread, and the runs need a runtime of their own.
    let runs = fixture["workflow"]["input"][0]["runs"].clone();
    let holding = thread::spawn(move || {
        let (_value, one, _) = memory(large);
        let runs = runs.as_array().expect("runs").iter();
        runs.filter(|run| {
            let recorded = record(run.as_str().expect("the name of a run"));
            let (_copy, history, _) = memory(|| recorded.clone());
            let environment = environment();
            let (report, _, most) = memory(|| environment.replay(&recorded));
            report.expect("replay");
            println!("{run}: {most} at most, {history} for the history, {one} for one value");
            // One value, and the same value on its way from the payload to the workflow.
            most > history + 3 * one
        })
        .cloned()
        .collect::<Value>()
    })
    .join()
    .map_err(|_| "a run failed")?;
    let observed = json!({ "holding": holding });
    fixture_matches(&fixture["expected"], &observed, "many results")?;
    Ok(observed)
}

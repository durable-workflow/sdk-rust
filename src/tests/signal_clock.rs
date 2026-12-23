//! The clock after a signal wait shows when the signal arrived (.github#957).
//! A run that went on without the marker keeps its clock.

use super::*;
use crate::testing::{WorkflowEnvironment, WorkflowHistory};

const HOUR: u64 = 3600;
const MARKER: &str = "durable-workflow:signal-clock";

#[derive(Clone, Copy)]
enum Step {
    Sleep(u64),
    Signal,
    SideEffect,
    Read,
}
use Step::{Read, SideEffect, Signal, Sleep};

/// Runs the steps and returns the clock at each read, in seconds since the
/// start. After a read the workflow sleeps for as long as the clock says, so a
/// replay that reads another time asks for another timer.
fn environment(steps: &'static [Step], signals: &[u64]) -> WorkflowEnvironment {
    let mut environment = WorkflowEnvironment::new().unwrap();
    let start: jiff::Timestamp = "2026-12-21T09:00:00Z".parse().unwrap();
    environment.start_time(start);
    environment.register_workflow("clock", move |ctx, _| async move {
        let mut reads = Vec::new();
        for step in steps {
            match step {
                Sleep(seconds) => ctx.sleep(Duration::from_secs(*seconds)).await?,
                Signal => {
                    ctx.wait_signal("approve").await?;
                }
                SideEffect => {
                    ctx.side_effect(|| 1)?;
                }
                Read => {
                    let Ok(now) = ctx.replay_now() else {
                        reads.push(-1);
                        continue;
                    };
                    assert_eq!(ctx.replay_now()?, now);
                    let passed = now.as_second() - start.as_second();
                    reads.push(passed);
                    ctx.sleep(Duration::from_secs(passed as u64)).await?;
                }
            }
        }
        Ok(json!(reads))
    });
    for after in signals {
        environment
            .signal_after(Duration::from_secs(*after), "approve", json!({}))
            .unwrap();
    }
    environment
}

fn markers(history: &WorkflowHistory) -> usize {
    let is_marker = |event: &&HistoryEvent| event.payload["change_id"] == MARKER;
    history.events().iter().filter(is_marker).count()
}

async fn run(
    steps: &'static [Step],
    signals: &[u64],
) -> (Value, WorkflowHistory, WorkflowEnvironment) {
    let mut environment = environment(steps, signals);
    let result = environment.run_workflow("clock", json!({})).await.unwrap();
    let history = environment.last_history().unwrap().clone();
    (result, history, environment)
}

#[tokio::test]
async fn the_clock_shows_when_the_signal_arrived() {
    let h = |hours: i64| hours * HOUR as i64;
    type Case = (
        &'static str,
        &'static [Step],
        &'static [u64],
        Vec<i64>,
        usize,
    );
    let cases: Vec<Case> = vec![
        (
            "one signal",
            &[Sleep(HOUR), Signal, Read],
            &[3 * HOUR],
            vec![h(3)],
            1,
        ),
        (
            "no step before",
            &[Signal, Read],
            &[3 * HOUR],
            vec![h(3)],
            1,
        ),
        (
            "a signal before the wait",
            &[Sleep(HOUR), Signal, Read],
            &[60],
            vec![h(1)],
            0,
        ),
        (
            "the last of two waits",
            &[Sleep(HOUR), Signal, Signal, Read],
            &[2 * HOUR, 4 * HOUR],
            vec![h(4)],
            1,
        ),
        (
            "two waits, two reads",
            &[Sleep(HOUR), Signal, Read, Signal, Read],
            &[3 * HOUR, 9 * HOUR],
            // The first read sleeps, so the second wait starts later.
            vec![h(3), h(9)],
            1,
        ),
        (
            "a step after the signal",
            &[Sleep(HOUR), Signal, Sleep(60), Read],
            &[3 * HOUR],
            vec![h(3) + 60],
            0,
        ),
        (
            "an unavailable clock stays unavailable",
            &[Sleep(HOUR), SideEffect, Signal, Read],
            &[3 * HOUR],
            vec![-1],
            0,
        ),
        ("no read", &[Sleep(HOUR), Signal], &[3 * HOUR], vec![], 0),
    ];
    for (name, steps, signals, reads, marked) in cases {
        let (result, history, environment) = run(steps, signals).await;
        assert_eq!(
            (result, markers(&history)),
            (json!(reads), marked),
            "{name}"
        );
        environment.replay(&history).expect(name);
    }
}

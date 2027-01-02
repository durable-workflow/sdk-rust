//! Started conditions that the workflow makes true, without a Server.
use durable_workflow::{json, testing::WorkflowEnvironment};
use std::time::Duration;

mod started_conditions_support;
use started_conditions_support::{register, FORMS, WORKFLOW_TYPE};

#[tokio::test]
async fn a_started_condition_ends_when_the_workflow_makes_it_true() {
    for (form, wanted) in FORMS {
        let mut env = WorkflowEnvironment::new().unwrap();
        register(env.worker_mut());
        env.signal_after(Duration::from_secs(1), "go", json!([]))
            .unwrap();
        let result = env.run_workflow(WORKFLOW_TYPE, json!([form])).await;
        assert_eq!(result.unwrap(), json!(wanted), "{form}");
        if form.contains("fails") {
            continue; // History doesn't have the error, so a finished run has none to replay.
        }
        let history = env.last_history().unwrap().clone();
        let replay = env.replay(&history);
        assert!(
            replay.as_ref().is_ok_and(|replay| replay.completed),
            "{form}: {replay:?}: {}",
            history.export()["history_events"]
        );
    }
}

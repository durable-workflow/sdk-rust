//! Build the public task and request types from a downstream crate, without
//! private helpers. They are `#[non_exhaustive]` from 6.0.0 (#505), so a
//! downstream crate uses their constructors and assigns any other field.

use durable_workflow::{ActivityTask, QueryTask, Value, WorkflowTask};

#[test]
fn tasks_are_constructible_with_constructors_and_field_assignment() {
    let mut workflow = WorkflowTask::new("workflow-task", "example");
    workflow.workflow_id = Some("workflow".into());
    let mut activity = ActivityTask::new("activity-task", "example");
    activity.arguments = Some(Value::Null);
    let mut query = QueryTask::new("query-task", "example", "status");
    query.run_status = Some("running".into());

    assert_eq!(workflow.workflow_task_attempt, 1);
    assert!(workflow.history_events.is_empty());
    assert_eq!(activity.attempt_number, 1);
    assert_eq!(query.query_task_attempt, 1);
    assert_eq!(workflow.payload_codec, "avro");
    assert_eq!(workflow.payload_codec, activity.payload_codec);
    assert_eq!(activity.payload_codec, query.payload_codec);
}

#[test]
fn cancellation_request_is_constructible_and_matched_with_rest_pattern() {
    use durable_workflow::{CancellationCause, CancellationRequest};
    let request =
        CancellationRequest::new("request-1", "2026-10-01T00:00:00Z", "2026-10-01T00:00:30Z");
    assert_eq!(request.cause(), CancellationCause::Requested);
    let CancellationRequest {
        request_id,
        requested_at,
        cleanup_deadline_at,
        history_refresh_page_token,
        context,
        ..
    } = request;
    assert_eq!(request_id, "request-1");
    assert_ne!(requested_at, cleanup_deadline_at);
    assert!(history_refresh_page_token.is_none());
    assert!(context.is_none());
}

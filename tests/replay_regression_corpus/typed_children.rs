use durable_workflow::{json, ChildWorkflowOptions, Result, Worker, WorkflowContext};
use serde::{de::DeserializeOwned, Serialize};
use std::future::Future;

pub(super) const WORKFLOW: &str = "corpus.typed-child-result";

// The same fixture consumer can build against the predecessor for the
// counterfactual. On the candidate, the inherent method owns the binding.
#[allow(dead_code)]
trait ChildBindingCompatibility {
    fn start_child_workflow_typed<I: Serialize + Send, O: DeserializeOwned>(
        &self,
        workflow_type: &'static str,
        options: ChildWorkflowOptions,
        arguments: I,
    ) -> impl Future<Output = Result<O>> + Send;
}

impl ChildBindingCompatibility for WorkflowContext {
    async fn start_child_workflow_typed<I: Serialize + Send, O: DeserializeOwned>(
        &self,
        workflow_type: &'static str,
        options: ChildWorkflowOptions,
        arguments: I,
    ) -> Result<O> {
        self.start_child_workflow_avro_value(workflow_type, options, arguments)
            .await?
            .result
            .deserialize()
    }
}

pub(super) fn register(worker: &mut Worker) {
    worker.register_workflow(WORKFLOW, |context, _| async move {
        let result = context
            .start_child_workflow_typed::<_, i64>(
                "decode-recovery.child",
                ChildWorkflowOptions::new("regression-corpus"),
                (),
            )
            .await;
        Ok(json!(result.unwrap_or_default()))
    });
}

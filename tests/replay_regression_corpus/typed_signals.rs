use durable_workflow::{json, AvroValue, Result, Worker, WorkflowContext};
use serde::de::DeserializeOwned;
use std::{future::Future, time::Duration};

pub(super) const WORKFLOW: &str = "corpus.typed-signal-wait";

// The regression runner builds the same consumer on main and on the
// candidate. Main uses the equivalent application-side conversion through
// this trait. On the candidate, Rust selects the SDK's inherent method.
#[allow(dead_code)]
trait SignalReaderCompatibility {
    fn wait_signal_as<T: DeserializeOwned>(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<T>> + Send;
}

impl SignalReaderCompatibility for WorkflowContext {
    async fn wait_signal_as<T: DeserializeOwned>(&self, name: &str) -> Result<T> {
        AvroValue::Array(self.wait_signal_avro_value(name).await?).deserialize()
    }
}

pub(super) fn register(worker: &mut Worker) {
    worker.register_workflow(WORKFLOW, |context, _| async move {
        let (amount,) = context.wait_signal_as::<(i64,)>("adjust").await?;
        context.sleep(Duration::from_secs(2)).await?;
        Ok(json!(amount))
    });
}

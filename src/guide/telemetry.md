# OpenTelemetry

Enable the crate's `telemetry` feature. Set up your OpenTelemetry provider and exporter as for
any other program, then pass the telemetry to the worker:

```rust,no_run
# #[cfg(feature = "telemetry")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use durable_workflow::{Client, Worker};
use durable_workflow::telemetry::ExecutionTelemetry;
opentelemetry::global::set_text_map_propagator(
    opentelemetry_sdk::propagation::TraceContextPropagator::new(),
);
let client = Client::builder("http://localhost:8080").build()?;
let worker = Worker::new(client, "orders").telemetry(ExecutionTelemetry::new());
# Ok(())
# }
# #[cfg(not(feature = "telemetry"))]
# fn main() {}
```

The worker emits a span for each workflow task and each attempt of an activity. If the Server
supports it, they belong to the trace of the program that started the run. For that, pass the
telemetry to this program's client too, with
[`Client::with_telemetry`](crate::Client::with_telemetry). A step that is only replayed emits no
span.

Baggage isn't passed on unless you name its keys with
[`with_baggage_allowlist`](crate::telemetry::ExecutionTelemetry::with_baggage_allowlist). For log
lines, [`current_log_context`](crate::telemetry::current_log_context) returns the IDs of the
workflow, the task and the span.

Give your exporter a time limit, and shut the provider down after the worker has stopped.
Otherwise the last spans can be lost.

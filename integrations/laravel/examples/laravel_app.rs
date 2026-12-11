//! A minimal Laravel for Rust application with Durable Workflow.
//!
//! ```sh
//! # Run a worker for the order workflow:
//! cargo run --example laravel_app -- durable-workflow:work
//! # Serve the HTTP routes that start, approve and query orders:
//! cargo run --example laravel_app
//! ```
//!
//! Configure the Server with `DURABLE_WORKFLOW_SERVER_URL`, `DURABLE_WORKFLOW_AUTH_TOKEN` and the
//! other `DURABLE_WORKFLOW_*` variables, in the environment or in `.env`.

#[path = "../tests/support/app.rs"]
mod app;

fn main() -> std::process::ExitCode {
    app::configure().run()
}

//! The signal that asks a worker process to stop.

/// Wait until the process is asked to stop: by SIGTERM, which `docker stop`,
/// systemd and Kubernetes send, or by Ctrl+C.
///
/// Pass it to [`Worker::run_until`](crate::Worker::run_until), so that the worker
/// finishes its running tasks before the process ends:
///
/// ```no_run
/// # async fn run(worker: durable_workflow::Worker) -> durable_workflow::Result<()> {
/// worker.run_until(durable_workflow::stop_signal()).await
/// # }
/// ```
///
/// From the first poll on, these signals no longer end the process by
/// themselves. Call it within a Tokio runtime. On systems without Unix signals,
/// it waits for Ctrl+C only.
pub async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => tokio::select! {
                () = interrupt() => {}
                _ = terminate.recv() => {}
            },
            Err(error) => {
                tracing::warn!(target: "durable_workflow::worker", "can't listen for SIGTERM: {error}");
                interrupt().await;
            }
        }
    }
    #[cfg(not(unix))]
    interrupt().await;
}

async fn interrupt() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        // Without the handler, Ctrl+C still ends the process.
        tracing::warn!(target: "durable_workflow::worker", "can't listen for Ctrl+C: {error}");
        std::future::pending::<()>().await;
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::time::Duration;

    #[tokio::test]
    async fn sigterm_ends_the_wait() {
        let mut stop = std::pin::pin!(super::stop_signal());
        let early = tokio::time::timeout(Duration::from_millis(50), &mut stop).await;
        assert!(early.is_err(), "nobody asked the process to stop");
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .expect("kill");
        assert!(sent.success());
        tokio::time::timeout(Duration::from_secs(5), stop)
            .await
            .expect("the signal arrives");
    }
}

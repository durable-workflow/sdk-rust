use std::future::Future;
use std::sync::Arc;

use durable_workflow::{ActivityContext, ActivityError, Error, Result, Value, Worker};
use laravel::Application;
use serde::{Serialize, de::DeserializeOwned};

/// Register activities that run inside a fresh Laravel application scope on each attempt.
///
/// Return `laravel::Result<T>` from an activity that uses framework services. An ordinary
/// Laravel error becomes a retryable `LaravelActivityError` with a fixed message, so service
/// diagnostics stay out of workflow history. An explicit [`ActivityError`] keeps its type,
/// message and retry marker.
pub trait LaravelWorkerExt {
    /// Register a dynamic activity with JSON arguments and a JSON result.
    fn register_laravel_activity<F, Fut, E>(
        &mut self,
        activity_type: impl Into<String>,
        app: &Application,
        handler: F,
    ) where
        F: Fn(ActivityContext, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Value, E>> + Send + 'static,
        E: Into<laravel::Error> + 'static;

    /// Register an activity with one Serde request value and a Serde result.
    fn register_typed_laravel_activity<I, O, F, Fut, E>(
        &mut self,
        activity_type: impl Into<String>,
        app: &Application,
        handler: F,
    ) where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(ActivityContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + Send + 'static,
        E: Into<laravel::Error> + 'static;
}

impl LaravelWorkerExt for Worker {
    #[track_caller]
    fn register_laravel_activity<F, Fut, E>(
        &mut self,
        activity_type: impl Into<String>,
        app: &Application,
        handler: F,
    ) where
        F: Fn(ActivityContext, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Value, E>> + Send + 'static,
        E: Into<laravel::Error> + 'static,
    {
        let app = app.clone();
        let handler = Arc::new(handler);
        self.register_activity(activity_type, move |context, input| {
            let handler = Arc::clone(&handler);
            in_scope(app.clone(), async move || handler(context, input).await)
        });
    }

    #[track_caller]
    fn register_typed_laravel_activity<I, O, F, Fut, E>(
        &mut self,
        activity_type: impl Into<String>,
        app: &Application,
        handler: F,
    ) where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(ActivityContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + Send + 'static,
        E: Into<laravel::Error> + 'static,
    {
        let app = app.clone();
        let handler = Arc::new(handler);
        self.register_typed_activity(activity_type, move |context, input| {
            let handler = Arc::clone(&handler);
            in_scope(app.clone(), async move || handler(context, input).await)
        });
    }
}

async fn in_scope<O, E>(
    app: Application,
    handler: impl AsyncFnOnce() -> std::result::Result<O, E>,
) -> Result<O>
where
    E: Into<laravel::Error>,
{
    app.scope(handler).await.map_err(activity_failure)
}

fn activity_failure(error: impl Into<laravel::Error>) -> Error {
    let error = error.into();
    error
        .downcast_ref::<ActivityError>()
        .cloned()
        .unwrap_or_else(|| ActivityError::new("LaravelActivityError", "Laravel activity failed"))
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_scoped_service_failure_is_retryable_and_omits_private_diagnostics() {
        struct Service;
        impl Service {
            fn charge(&self) -> laravel::Result<()> {
                Err(laravel::Error::msg("synthetic service diagnostic"))
            }
        }

        let app = Application::configure()
            .with_services(|services| {
                services.instance(Service);
            })
            .create();
        let error = in_scope(app, async || {
            let service = laravel::resolve::<Service>().await.expect("activity scope");
            service.charge()
        })
        .await
        .unwrap_err();

        let Error::ActivityError(failure) = error else {
            panic!("expected an activity failure");
        };
        assert_eq!(
            failure,
            ActivityError::new("LaravelActivityError", "Laravel activity failed")
        );
    }

    #[test]
    fn explicit_failures_keep_public_metadata() {
        let expected = ActivityError::new("orders.closed", "Order is closed").non_retryable(true);
        for error in [
            activity_failure(expected.clone()),
            activity_failure(laravel::Error::from(expected.clone())),
        ] {
            let Error::ActivityError(failure) = error else {
                panic!("expected an activity failure");
            };
            assert_eq!(failure, expected);
        }
    }
}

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
/// message and retry marker. An abandoned SDK activity claim keeps its existing settlement.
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
    let sdk_failure = error
        .downcast_ref::<Error>()
        .and_then(sdk_activity_failure)
        .or_else(|| {
            error
                .chain()
                .filter_map(|cause| cause.downcast_ref::<Error>())
                .find_map(sdk_activity_failure)
        });
    if let Some(failure) = sdk_failure {
        return failure;
    }
    error
        .downcast_ref::<ActivityError>()
        .or_else(|| {
            error
                .chain()
                .find_map(|cause| cause.downcast_ref::<ActivityError>())
        })
        .cloned()
        .unwrap_or_else(|| ActivityError::new("LaravelActivityError", "Laravel activity failed"))
        .into()
}

fn sdk_activity_failure(error: &Error) -> Option<Error> {
    match error {
        Error::ActivityError(failure) => Some(failure.clone().into()),
        Error::ActivityExecutionAbandoned(message) => {
            Some(Error::ActivityExecutionAbandoned(message.clone()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as StdError;
    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Wrapped<E>(E);

    impl<E: StdError> fmt::Display for Wrapped<E> {
        fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
            output.write_str("wrapped activity error")
        }
    }

    impl<E: StdError + 'static> StdError for Wrapped<E> {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            Some(&self.0)
        }
    }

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
            activity_failure(laravel::Error::from(Error::from(expected.clone()))),
            activity_failure(Wrapped(Error::from(expected.clone()))),
            activity_failure(Wrapped(expected.clone())),
        ] {
            let Error::ActivityError(failure) = error else {
                panic!("expected an activity failure");
            };
            assert_eq!(failure, expected);
        }
    }

    #[test]
    fn abandoned_claims_retain_the_sdk_settlement_signal() {
        let message = "activity claim no longer belongs to the worker";
        let abandoned = || Error::ActivityExecutionAbandoned(message.into());
        for error in [
            activity_failure(laravel::Error::from(abandoned())),
            activity_failure(Wrapped(abandoned())),
        ] {
            assert!(
                matches!(error, Error::ActivityExecutionAbandoned(detail) if detail == message)
            );
        }
    }

    #[tokio::test]
    async fn each_attempt_gets_a_fresh_scope() {
        struct ScopedService(usize);

        async fn instance() -> usize {
            laravel::once(|| async { laravel::resolve::<ScopedService>().await.unwrap().0 }).await
        }

        let constructions = Arc::new(AtomicUsize::new(0));
        let app = Application::configure()
            .with_services({
                let constructions = Arc::clone(&constructions);
                move |services| {
                    let constructions = Arc::clone(&constructions);
                    services.bind(move |_| {
                        let constructions = Arc::clone(&constructions);
                        async move {
                            Ok(ScopedService(
                                constructions.fetch_add(1, Ordering::Relaxed) + 1,
                            ))
                        }
                    });
                }
            })
            .create();

        for expected in [1, 2] {
            let ids = in_scope(app.clone(), async || -> laravel::Result<_> {
                Ok((instance().await, instance().await))
            })
            .await
            .unwrap();
            assert_eq!(ids, (expected, expected));
        }
        assert_eq!(constructions.load(Ordering::Relaxed), 2);
    }
}

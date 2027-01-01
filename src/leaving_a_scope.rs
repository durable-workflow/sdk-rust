//! Where the run's cancellation arrives if a scope got it first (.github#904):
//! where the scope's error leaves the outermost [`WorkflowContext::cancellation_scope`].
//! The code there gets one error for both, and its next step is a cleanup step.

use super::*;
use std::error::Error as StdError;

/// How far to follow `source()`: a chain could be a circle.
const MAX_SOURCES: usize = 64;

/// The scopes of [`WorkflowContext::cancellation_scope`].
#[derive(Debug, Default)]
pub(super) struct ScopeBodies {
    /// The scopes whose bodies are around the code that runs now.
    around: Vec<String>,
    opened: BTreeSet<String>,
    ended: BTreeSet<String>,
}

impl WorkflowState {
    /// Whether the code runs in a scope that is shielded from its parent, and
    /// that `scope` is outside of.
    pub(super) fn in_a_scope_shielded_from(&self, scope: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        let opening = |scope: &str| {
            let mut openings = replay.tree.openings.values();
            openings.find(|opening| opening.scope_id == scope)
        };
        let inside = |around: &str| {
            let parent = |scope: &&str| opening(scope).map(|o| o.parent_scope_id.as_str());
            std::iter::successors(Some(scope), parent).any(|scope| scope == around)
        };
        let mut around = self.scope_bodies.around.iter();
        around.any(|around| opening(around).is_some_and(|o| o.shield_parent) && !inside(around))
    }

    /// At the end of a task no code runs, and the workflow waits in every scope
    /// that it hasn't left.
    pub(super) fn waits_in_its_scopes(&mut self, waits: bool) {
        let bodies = &mut self.scope_bodies;
        bodies.around = match waits {
            true => bodies.opened.difference(&bodies.ended).cloned().collect(),
            false => Vec::new(),
        };
    }

    /// Whether the body of `scope` has returned, or the workflow dropped it.
    pub(super) fn has_left(&self, scope: &str) -> bool {
        self.scope_bodies.ended.contains(scope)
    }

    /// Whether `error` is the cancellation that this replay raised in a scope
    /// for the run's request. In a child, the parent's request comes first in
    /// the lineage, so every entry counts.
    pub(super) fn is_run_cancellation_of_a_scope(
        &self,
        error: &CancellationScopeRequested,
    ) -> bool {
        let Some(request) = &self.cancellation_history.request else {
            return false;
        };
        let raised = self.scope_delivery.as_ref().is_some_and(|replay| {
            let scope = error.context.scope_id();
            replay
                .contexts
                .get(scope)
                .is_some_and(|(context, _)| *context == error.context)
                && replay
                    .consumed_delivery_for_scope(scope)
                    .is_some_and(|delivery| delivery.boundary == error.delivery)
        });
        raised
            && error
                .context
                .lineage()
                .iter()
                .any(|entry| entry.scope_id() == "root" && entry.request_id() == request.request_id)
    }

    /// The same for an error that names it as its cause.
    fn names_run_cancellation(&self, error: &Error) -> bool {
        let first: &(dyn StdError + 'static) = error;
        std::iter::successors(Some(first), |&error| error.source())
            .take(MAX_SOURCES)
            .any(|error| match error.downcast_ref::<Error>() {
                Some(Error::CancellationScopeRequested(scoped)) => {
                    self.is_run_cancellation_of_a_scope(scoped)
                }
                _ => error
                    .downcast_ref::<CancellationScopeRequested>()
                    .is_some_and(|scoped| self.is_run_cancellation_of_a_scope(scoped)),
            })
    }

    /// The run's cancellation arrives here, with an error that names it.
    /// Pending: the Server has to record the delivery first.
    fn receive_run_cancellation(&mut self) -> Poll<Result<()>> {
        if self.cancellation_consumed
            || self.cancellation_shield_depth > 0
            || !self.scope_bodies.around.is_empty()
        {
            return Poll::Ready(Ok(()));
        }
        let Some(request) = &self.cancellation_history.request else {
            return Poll::Ready(Ok(()));
        };
        let request_id = request.request_id.clone();
        if let Some(recorded) = self.recorded_commands.get(self.command_cursor) {
            let delivered = matches!(
                recorded,
                RecordedCommand::CancellationBoundary {
                    call_kind: CancellationCallKind::CancellationScope,
                    original: None,
                    ..
                }
            );
            if !delivered {
                return Poll::Ready(Err(invalid_recorded_history(
                    "cooperative_cancellation_call_mismatch",
                    recorded.sequence(),
                    recorded.shape(),
                    "the end of a cancelled scope",
                    "the run's cancellation arrives where the scope's error leaves the outermost scope",
                )));
            }
            self.command_cursor += 1;
            self.cancellation_consumed = true;
            self.cancel_requested = true;
            // Moves the workflow's clock, too.
            drop(self.cancellation_error());
            return Poll::Ready(Ok(()));
        }
        if let Some(replay) = &mut self.scope_delivery {
            replay.active_scope = "root".into();
        }
        let Some(sequence) = self.next_sequence() else {
            return Poll::Ready(Ok(()));
        };
        match self.prepare_cancellation_delivery(CancellationDelivery {
            request_id,
            sequence,
            call_kind: CancellationCallKind::CancellationScope,
            sequence_span: 1,
            operation_sequence: None,
            operation_sequence_span: 1,
        }) {
            Ok(true) => Poll::Pending,
            Ok(false) => Poll::Ready(Ok(())),
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

/// The body of a scope. It ends when it returns, or when the workflow drops it.
struct Body<'a> {
    ctx: &'a WorkflowContext,
    scope: &'a str,
}

impl Drop for Body<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.ctx.state.lock() {
            state.scope_bodies.ended.insert(self.scope.to_owned());
        }
    }
}

impl WorkflowContext {
    /// Run the body of a scope, and give the code around the outermost scope
    /// the run's cancellation with the scope's error.
    pub(super) async fn run_scope_body<T>(
        &self,
        scope: &str,
        body: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let state = || self.state.lock().map_err(|_| Error::WorkflowStatePoisoned);
        state()?.scope_bodies.opened.insert(scope.to_owned());
        let open = Body { ctx: self, scope };
        let mut body = std::pin::pin!(body);
        let outcome = std::future::poll_fn(|cx| {
            state()?.scope_bodies.around.push(scope.to_owned());
            let outcome = body.as_mut().poll(cx);
            state()?.scope_bodies.around.pop();
            outcome
        })
        .await;
        drop(open);
        if let Err(error) = &outcome {
            std::future::poll_fn(|_| {
                let received = {
                    let mut state = state()?;
                    if !state.names_run_cancellation(error) {
                        return Poll::Ready(Ok(()));
                    }
                    if state.starting.now() {
                        state.starting.leaves_scope = true;
                        return Poll::Ready(Ok(()));
                    }
                    state.receive_run_cancellation()
                };
                self.unless_fault(received)
            })
            .await?;
        }
        outcome
    }

    /// What a call returns to the code that awaits it. Outside every body, an
    /// error of a step in an ended scope leaves the scope here.
    pub(super) fn leave_scope<T>(&self, outcome: Poll<Result<T>>) -> Poll<Result<T>> {
        let outcome = self.leave_ended_scope(self.unless_fault(outcome));
        self.unless_fault(outcome)
    }

    fn leave_ended_scope<T>(&self, outcome: Poll<Result<T>>) -> Poll<Result<T>> {
        let Poll::Ready(Err(Error::CancellationScopeRequested(scoped))) = &outcome else {
            return outcome;
        };
        let received = match self.state.lock() {
            Ok(mut state) => {
                if !state
                    .scope_bodies
                    .opened
                    .contains(&self.cancellation_scope_id)
                    || !state.is_run_cancellation_of_a_scope(scoped)
                {
                    return outcome;
                }
                if state.starting.now() {
                    state.starting.leaves_scope = true;
                    return outcome;
                }
                state.receive_run_cancellation()
            }
            Err(_) => Poll::Ready(Err(Error::WorkflowStatePoisoned)),
        };
        std::task::ready!(received)?;
        outcome
    }

    /// The same for a call that had its error when it was started.
    pub(super) fn leave_scope_after_start(&self) -> Poll<Result<()>> {
        match self.state.lock() {
            Ok(mut state) => state.receive_run_cancellation(),
            Err(_) => Poll::Ready(Err(Error::WorkflowStatePoisoned)),
        }
    }
}

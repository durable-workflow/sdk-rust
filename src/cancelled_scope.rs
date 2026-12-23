//! Steps in a scope whose cancellation the workflow already received
//! (.github#916), and steps that this worker can't run (.github#917).

use super::*;

/// How many steps in a cancelled scope one task ends without any other
/// progress. Each ends at once, so a workflow that repeats one in a loop would
/// never give its task back.
const MAX_STEPS_AFTER_DELIVERY: u32 = 1000;

/// The steps a task ended in cancelled scopes, and where it last did.
#[derive(Debug, Default)]
pub(super) struct StepsAfterDelivery {
    count: u32,
    at: usize,
}

impl WorkflowState {
    /// Whether the workflow received the cancellation of `scope`.
    fn scope_delivered(&self, scope: &str) -> bool {
        scope != "root"
            && self
                .scope_delivery
                .as_ref()
                .is_some_and(|replay| replay.contexts.contains_key(scope))
    }

    /// `scope`, or the nearest scope around it that isn't cancelled.
    fn uncancelled_scope(&self, scope: &str) -> String {
        let mut scope = scope;
        while self.scope_delivered(scope) {
            scope = self
                .scope_delivery
                .as_ref()
                .and_then(|replay| {
                    replay
                        .tree
                        .openings
                        .values()
                        .find(|opening| opening.scope_id == scope)
                })
                .map_or("root", |opening| opening.parent_scope_id.as_str());
        }
        scope.to_owned()
    }

    /// Fail the task with `error`, because this worker can't run the step. It
    /// isn't a failure of the step, so the workflow's code must not handle it:
    /// a saga would compensate although nothing failed. A worker that can run
    /// the step goes on with the run.
    pub(super) fn refuse_step(&mut self, error: Error) {
        self.step_fault.get_or_insert(error);
    }

    /// How a step ends that couldn't start: it stays pending once the task has
    /// to fail, so that no code of the workflow runs after it.
    pub(super) fn end_step<T>(&mut self, error: Error) -> Poll<Result<T>> {
        if self.step_fault.is_some() {
            // A query sees the state that the failed task leaves behind.
            self.observation_frontier = true;
            Poll::Pending
        } else {
            Poll::Ready(Err(error))
        }
    }

    /// The scope a member that history records at `sequence` belongs to.
    pub(super) fn recorded_member_scope(&self, sequence: u64) -> String {
        self.cancellation_scope_memberships
            .get(&sequence)
            .cloned()
            .unwrap_or_else(|| "root".into())
    }
}

impl WorkflowContext {
    /// Whether a new step in this context's scope only returns the scope's
    /// cancellation, because the workflow already received it.
    pub(super) fn scope_is_over(&self, state: &WorkflowState) -> bool {
        state.cancellation_shield_depth == 0 && state.scope_delivered(&self.cancellation_scope_id)
    }

    /// Whether the next recorded step belongs to this context's scope.
    pub(super) fn next_step_is_in_scope(&self, state: &WorkflowState) -> bool {
        let scope = &self.cancellation_scope_id;
        state
            .recorded_commands
            .get(state.command_cursor)
            .is_some_and(|recorded| match recorded {
                RecordedCommand::CancellationScope {
                    parent_scope_id, ..
                } => parent_scope_id == scope,
                recorded => {
                    state
                        .cancellation_scope_memberships
                        .get(&recorded.sequence())
                        == Some(scope)
                }
            })
    }

    /// End a step that joins a scope after the workflow received the scope's
    /// cancellation. The Server admits no step there, so the step returns the
    /// same cancellation and nothing is sent. A step that history records in
    /// the scope replays as recorded.
    pub(super) fn end_step_after_delivery(&self, state: &mut WorkflowState) -> Result<()> {
        if !self.scope_is_over(state) {
            return Ok(());
        }
        if self.next_step_is_in_scope(state) {
            return Ok(());
        }
        let scope = &self.cancellation_scope_id;
        let replay = state.scope_delivery.as_ref().expect("scope was delivered");
        let delivered = replay.consumed_delivery_for_scope(scope).ok_or_else(|| {
            Error::InvalidCooperativeCancellation(
                "scoped request lacks its consumed original delivery".into(),
            )
        })?;
        let cancelled_scope = delivered.context.scope_id().to_owned();
        let cancelled = Error::CancellationScopeRequested(Box::new(CancellationScopeRequested {
            context: replay.contexts[scope]
                .0
                .clone()
                .with_replay(Some(Arc::downgrade(&self.state))),
            delivery: delivered.boundary.clone(),
        }));
        let at = state.command_cursor + state.commands.len();
        let steps = &mut state.steps_after_delivery;
        if steps.at != at {
            *steps = StepsAfterDelivery { count: 0, at };
        }
        steps.count += 1;
        if steps.count > MAX_STEPS_AFTER_DELIVERY {
            state.refuse_step(Error::CancelledScopeLoop(format!(
                "workflow tried more than {MAX_STEPS_AFTER_DELIVERY} steps in the cancelled scope {cancelled_scope}: \
                 return from the scope's body when a step returns its cancellation, and run cleanup after the scope or under cancellation_shield()"
            )));
        }
        Err(cancelled)
    }

    /// Shielded cleanup that starts after its scope's cancellation arrived
    /// belongs to the nearest scope that isn't cancelled, or to the run. A timer
    /// stays in the cancelled scope, where the Server takes it as cleanup.
    pub(super) fn leave_cancelled_scope(&mut self) {
        if self.cancellation_scope_id == "root" {
            return;
        }
        let scope = match self.state.lock() {
            Ok(state) if state.cancellation_shield_depth > 0 => {
                state.uncancelled_scope(&self.cancellation_scope_id)
            }
            _ => return,
        };
        self.cancellation_scope_id = scope;
    }

    /// The scope a new scope opens in. A shielded one opens outside its
    /// cancelled parent.
    pub(super) fn opening_parent(&self, state: &WorkflowState, shield_parent: bool) -> String {
        if shield_parent || state.cancellation_shield_depth > 0 {
            state.uncancelled_scope(&self.cancellation_scope_id)
        } else {
            self.cancellation_scope_id.clone()
        }
    }

    pub(super) fn in_scope(&self, scope: String) -> Self {
        let mut ctx = self.clone();
        ctx.cancellation_scope_id = scope;
        ctx
    }

    /// A parallel group or selection starts with its first member's scope.
    pub(super) fn group_context(&self, first: &ParallelOperation) -> Self {
        let mut ctx = self.clone();
        if !matches!(first, ParallelOperation::Timer(_)) {
            ctx.leave_cancelled_scope();
        }
        ctx
    }
}

/// How a parallel group or selection ends that couldn't start.
pub(super) fn end_group<T>(ctx: &WorkflowContext, error: Error) -> Poll<Result<T>> {
    match ctx.state.lock() {
        Ok(mut state) => state.end_step(error),
        Err(_) => Poll::Ready(Err(Error::WorkflowStatePoisoned)),
    }
}

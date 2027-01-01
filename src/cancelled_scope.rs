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

/// A step whose values payload protection doesn't cover.
#[derive(Clone, Copy, Debug)]
pub(super) enum UncoveredStep {
    LocalActivity,
    WorkerSession,
    ExternalSignal,
    NexusOperation,
    WorkflowStream,
    MessageStream,
}

impl UncoveredStep {
    #[cfg(feature = "payload-protection")]
    fn error(self) -> Error {
        Error::PayloadProtection(payload_protection::ProtectionError::NotCovered(match self {
            Self::LocalActivity => "Payload protection doesn't cover local activities, so this workflow can't run one while protection is on.",
            Self::WorkerSession => "Payload protection doesn't cover worker sessions, so this workflow can't run an activity in one while protection is on.",
            Self::ExternalSignal => "Payload protection doesn't cover signals to other workflows, so this workflow can't send one while protection is on.",
            Self::NexusOperation => "Payload protection doesn't cover Nexus operations, so this workflow can't start one while protection is on.",
            Self::WorkflowStream => "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on.",
            Self::MessageStream => "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on.",
        }))
    }

    /// Protection is never on without its feature.
    #[cfg(not(feature = "payload-protection"))]
    fn error(self) -> Error {
        Error::Codec(format!("{self:?} isn't covered by payload protection"))
    }
}

impl WorkflowState {
    /// What the task sends if it ends the run at an uncovered step: what the
    /// workflow did before it, and the failure.
    pub(super) fn end_of_uncovered_run(&mut self) -> Option<WorkflowTaskDecision> {
        let (before, step) = self.uncovered_step.take()?;
        let mut commands = std::mem::take(&mut self.update_answers);
        self.commands.truncate(before);
        // The Server takes no group without all its members.
        commands.extend(
            std::mem::take(&mut self.commands)
                .into_iter()
                .take_while(|command| command.get("parallel_group_path").is_none()),
        );
        commands.push(workflow_failure_command(&step.error(), None, true));
        Some(WorkflowTaskDecision::without_message_streams(commands))
    }

    /// Note how many shields a scope that opens stands in. One that isn't
    /// shielded from its parent stands where the parent does.
    pub(super) fn scope_opened(&mut self, scope: &str, parent: &str, shield_parent: bool) {
        let shields = match shield_parent {
            true => self.cancellation_shield_depth,
            false => self.scope_shields.get(parent).copied().unwrap_or(0),
        };
        if shields > 0 {
            self.scope_shields.insert(scope.to_owned(), shields);
        }
    }

    /// Whether a shield began since `scope` opened and hasn't ended. A scope that
    /// is shielded from its parent is a shield around its body, also for a step
    /// that the workflow awaits in it and started outside of it.
    fn shielded_since(&self, scope: &str) -> bool {
        self.cancellation_shield_depth > self.scope_shields.get(scope).copied().unwrap_or(0)
            || self.in_a_scope_shielded_from(scope)
    }

    /// Whether a shield holds the run's cancellation back.
    pub(super) fn shielded_from_the_run(&self) -> bool {
        self.shielded_since("root")
    }

    /// Whether a shield holds this cancellation back: one that began after the
    /// scope opened whose cancellation was requested. The run's cancellation
    /// comes from outside every shield.
    pub(super) fn shield_holds(&self, context: &ScopedCancellationContext) -> bool {
        let requested = context
            .lineage()
            .iter()
            .find(|entry| entry.workflow_run_id() == context.workflow_run_id());
        self.shielded_since(requested.map_or("root", |entry| entry.scope_id()))
    }

    /// Whether a shield holds back the cancellation of `scope`, which the
    /// workflow already received.
    pub(super) fn shielded_from_delivered(&self, scope: &str) -> bool {
        self.scope_delivery
            .as_ref()
            .and_then(|replay| replay.contexts.get(scope))
            .is_some_and(|(context, _)| self.shield_holds(context))
    }

    /// Whether the workflow received the cancellation of `scope`.
    pub(super) fn scope_delivered(&self, scope: &str) -> bool {
        scope != "root"
            && self
                .scope_delivery
                .as_ref()
                .is_some_and(|replay| replay.contexts.contains_key(scope))
    }

    /// The cancellation of `scope`, which the workflow already received. It
    /// sees it here.
    pub(super) fn scope_cancellation(
        &mut self,
        scope: &str,
        state: &Arc<Mutex<WorkflowState>>,
    ) -> Result<Error> {
        self.see_scope_cancellation(scope);
        let replay = self.scope_delivery.as_ref().expect("scope was delivered");
        let delivered = replay.consumed_delivery_for_scope(scope).ok_or_else(|| {
            Error::InvalidCooperativeCancellation(
                "scoped request lacks its consumed original delivery".into(),
            )
        })?;
        let (context, _) = &replay.contexts[scope];
        Ok(Error::CancellationScopeRequested(Box::new(
            CancellationScopeRequested {
                context: context.clone().with_replay(Some(Arc::downgrade(state))),
                delivery: delivered.boundary.clone(),
            },
        )))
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

    /// End the run at a new step that payload protection doesn't cover, if it's
    /// on. The step stays pending, so that no code of the workflow runs after
    /// it: code that handles every error would go on without the step. Writing
    /// to a stream doesn't wait, so there the task drops what follows.
    pub(super) fn end_at_uncovered_step(&mut self, step: UncoveredStep) -> bool {
        if self.payloads_protected {
            self.uncovered_step
                .get_or_insert((self.commands.len(), step));
            self.observation_frontier = true;
        }
        self.payloads_protected
    }

    /// How a step ends that couldn't start: it stays pending once the task has
    /// to fail, so that no code of the workflow runs after it.
    pub(super) fn end_step<T>(&mut self, error: Error) -> Poll<Result<T>> {
        if self.step_fault.is_some() || self.uncovered_step.is_some() {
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
        let scope = &self.cancellation_scope_id;
        state.scope_delivered(scope) && !state.shielded_from_delivered(scope)
    }

    /// Whether the next recorded step was started in this context's scope. A
    /// timer of the scope's cleanup names the scope, too, but it isn't that step.
    pub(super) fn next_step_is_in_scope(&self, state: &WorkflowState) -> bool {
        let scope = &self.cancellation_scope_id;
        let cleans_up = |recorded: &&RecordedCommand| {
            let replay = state.scope_delivery.as_ref();
            replay.is_some_and(|replay| replay.cleanup_timers.contains_key(&recorded.sequence()))
        };
        state
            .recorded_commands
            .get(state.command_cursor)
            .filter(|recorded| !cleans_up(recorded))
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
        self.cancellation_again(state)
    }

    /// The scope's cancellation once more, if the workflow already received it.
    /// A shield doesn't change that.
    pub(super) fn cancellation_again(&self, state: &mut WorkflowState) -> Result<()> {
        let scope = &self.cancellation_scope_id;
        if !state.scope_delivered(scope) {
            return Ok(());
        }
        let cancelled = state.scope_cancellation(scope, &self.state)?;
        let at = state.command_cursor + state.commands.len();
        let steps = &mut state.steps_after_delivery;
        if steps.at != at {
            *steps = StepsAfterDelivery { count: 0, at };
        }
        steps.count += 1;
        if steps.count > MAX_STEPS_AFTER_DELIVERY {
            state.refuse_step(Error::CancelledScopeLoop(format!(
                "workflow tried more than {MAX_STEPS_AFTER_DELIVERY} steps in the cancelled scope {scope}: \
                 return from the scope's body when a step returns its cancellation, and run cleanup after the scope or under cancellation_shield()"
            )));
        }
        Err(cancelled)
    }

    /// Shielded cleanup that starts after its scope's cancellation arrived
    /// belongs to the nearest scope that isn't cancelled, or to the run.
    pub(super) fn leave_cancelled_scope(&mut self) {
        if self.cancellation_scope_id == "root" {
            return;
        }
        let scope = match self.state.lock() {
            Ok(state)
                if state.shielded_from_delivered(&self.cancellation_scope_id)
                    && !self.next_step_is_in_scope(&state) =>
            {
                state.uncancelled_scope(&self.cancellation_scope_id)
            }
            _ => return,
        };
        self.cancellation_scope_id = scope;
    }

    /// The same for a timer. It stays in the cancelled scope, where the Server
    /// takes it as cleanup. Not if the scope has a cancellation of its own, and
    /// that of a scope around it arrived instead: there the Server takes none.
    pub(super) fn leave_scope_cancelled_around(&mut self) {
        let cancelled_around = self.state.lock().is_ok_and(|state| {
            let scope = self.cancellation_scope_id.as_str();
            let replay = state.scope_delivery.as_ref();
            replay.is_some_and(|replay| {
                let own = replay.contexts.get(scope);
                let delivered = replay.consumed_delivery_for_scope(scope);
                own.zip(delivered).is_some_and(|((own, _), delivered)| {
                    let (own, delivered) = (own.root_context(), delivered.context.root_context());
                    own.root_request_id() != delivered.root_request_id()
                })
            })
        });
        if cancelled_around {
            self.leave_cancelled_scope();
        }
    }

    /// The scope a new scope opens in. A shielded one opens outside its
    /// cancelled parent.
    pub(super) fn opening_parent(&self, state: &WorkflowState, shield_parent: bool) -> String {
        if (shield_parent || state.shielded_since(&self.cancellation_scope_id))
            && !self.next_step_is_in_scope(state)
        {
            state.uncancelled_scope(&self.cancellation_scope_id)
        } else {
            self.cancellation_scope_id.clone()
        }
    }

    /// Whether a scope that opens now is shielded from its parent.
    pub(super) fn opens_shielded(&self, state: &WorkflowState) -> bool {
        state.shielded_since(&self.cancellation_scope_id)
    }

    pub(super) fn in_scope(&self, scope: String) -> Self {
        let mut ctx = self.clone();
        ctx.cancellation_scope_id = scope;
        ctx
    }

    /// A parallel group or selection starts with its first member's scope.
    pub(super) fn group_context(&self, first: &ParallelOperation) -> Self {
        let mut ctx = self.clone();
        if matches!(first, ParallelOperation::Timer(_)) {
            ctx.leave_scope_cancelled_around();
        } else {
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

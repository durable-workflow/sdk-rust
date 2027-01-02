//! Conditions whose wait is open. The workflow can make one true after the
//! worker has looked at it, for example one that it only started. So the worker
//! checks them again before it ends a task and before it runs a local activity.

use super::*;

pub(super) type Predicate = Arc<Mutex<Box<dyn Fn() -> Result<bool> + Send + 'static>>>;

pub(super) struct OpenCondition {
    ctx: WorkflowContext,
    predicate: Predicate,
    sequence: u64,
    path: Vec<ParallelGroupMetadata>,
    /// An earlier task opened the wait.
    recorded: bool,
    /// How the wait ended, once a check has found that.
    ended: Mutex<Option<Result<()>>>,
}

impl ConditionWaitCall {
    /// The condition is false, so the worker checks it again later.
    pub(super) fn check_again(&mut self, sequence: u64, recorded: bool) -> Result<()> {
        let open = Arc::new(OpenCondition {
            ctx: self.ctx.clone(),
            predicate: self.predicate.clone(),
            sequence,
            path: self.parallel_group_path.clone(),
            recorded,
            ended: Mutex::new(None),
        });
        self.ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?
            .open_conditions
            .push(Arc::downgrade(&open));
        self.open = Some(open);
        Ok(())
    }

    /// The end of the wait, if a check has found it.
    pub(super) fn ended_by_a_check(&mut self) -> Result<Option<ConditionWaitResult>> {
        let Some(open) = &self.open else {
            return Ok(None);
        };
        let ended = open.ended.lock();
        let Some(ended) = ended.map_err(|_| Error::WorkflowStatePoisoned)?.take() else {
            return Ok(None);
        };
        let mut state = self
            .ctx
            .state
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        state.consume_condition_result(open.sequence, true, &open.path);
        drop(state);
        self.open = None;
        ended?;
        self.resolved = true;
        Ok(Some(ConditionWaitResult::Satisfied))
    }
}

/// Whether the condition of an open wait is true. If an earlier task opened it, the
/// condition can read a signal that the worker doesn't declare.
pub(super) fn is_true(
    ctx: &WorkflowContext,
    condition: &Predicate,
    recorded: bool,
) -> Result<bool> {
    let set = |recorded| {
        let state = ctx.state.lock();
        let mut state = state.map_err(|_| Error::WorkflowStatePoisoned)?;
        Ok::<_, Error>(std::mem::replace(
            &mut state.evaluating_recorded_wait,
            recorded,
        ))
    };
    let condition = condition.lock();
    let condition = condition.map_err(|_| Error::WorkflowStatePoisoned)?;
    let before = set(recorded)?;
    let found = applied_messages::evaluate(ctx, condition.as_ref(), true);
    set(before)?;
    found
}

impl WorkflowContext {
    /// Check each open condition, in the order of the waits. If one has ended,
    /// the workflow may go on.
    pub(super) fn check_open_conditions(&self) -> Result<bool> {
        let open = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Error::WorkflowStatePoisoned)?;
            if state.task_has_fault()
                || state.goes_on_without_a_boundary()
                || state.observation_frontier
            {
                return Ok(false);
            }
            state.open_conditions.retain(|open| open.strong_count() > 0);
            state.open_conditions.clone()
        };
        let mut any = false;
        for condition in open.iter().filter_map(Weak::upgrade) {
            any |= condition.check()?;
        }
        Ok(any)
    }
}

impl OpenCondition {
    fn check(&self) -> Result<bool> {
        let mut ended = self
            .ended
            .lock()
            .map_err(|_| Error::WorkflowStatePoisoned)?;
        let state = || {
            let state = self.ctx.state.lock();
            state.map_err(|_| Error::WorkflowStatePoisoned)
        };
        if ended.is_some() || !state()?.can_still_end(self)? {
            return Ok(false);
        }
        let found = match is_true(&self.ctx, &self.predicate, self.recorded) {
            Ok(false) => return Ok(false),
            Ok(true) => {
                state()?.send_condition_end(self.sequence, &self.path);
                Ok(())
            }
            Err(error) => Err(error),
        };
        *ended = Some(found);
        Ok(true)
    }
}

impl WorkflowState {
    /// Not if a cancellation that the workflow hasn't seen yet arrives at it.
    fn can_still_end(&self, condition: &OpenCondition) -> Result<bool> {
        let scope = &condition.ctx.cancellation_scope_id;
        Ok(!self.scope_request_pending(scope, condition.sequence)?
            && !self.cancels_scope_now(scope))
    }

    /// The conditions whose ends this task sends.
    pub(super) fn sent_condition_ends(&self) -> impl Iterator<Item = u64> + '_ {
        let commands = self.commands.iter();
        let ends = commands.filter(|command| command["type"] == "resolve_condition_wait");
        ends.filter_map(|command| command["sequence"].as_u64())
    }

    /// Whether this task cancels the scope, or one around it that reaches it.
    fn cancels_scope_now(&self, scope: &str) -> bool {
        let Some(replay) = &self.scope_delivery else {
            return false;
        };
        let mut scope = scope;
        loop {
            if self.commands.iter().any(|command| {
                command["type"] == cancellation_scope::REQUEST_COMMAND
                    && command["scope_id"] == scope
            }) {
                return true;
            }
            let mut openings = replay.tree.openings.values();
            match openings.find(|opening| opening.scope_id == scope) {
                Some(opening) if !opening.shield_parent => scope = &opening.parent_scope_id,
                _ => return false,
            }
        }
    }
}

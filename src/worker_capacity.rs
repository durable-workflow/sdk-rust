use crate::{register_again, wait_for_worker_stop, Client, ManagedPollOutcome, Result, Worker};
use futures_util::{stream::FuturesUnordered, StreamExt};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex, PoisonError,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Debug)]
pub(super) struct TaskCapacity {
    permits: Arc<Semaphore>,
    polls: Arc<Semaphore>,
    active: Arc<AtomicUsize>,
    limit: usize,
}

impl TaskCapacity {
    pub(super) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            permits: Arc::new(Semaphore::new(limit)),
            polls: Arc::new(Semaphore::new(1)),
            active: Arc::new(AtomicUsize::new(0)),
            limit,
        })
    }

    pub(super) fn available(&self) -> usize {
        self.limit
            .saturating_sub(self.active.load(Ordering::SeqCst))
    }

    /// Whether a task runs.
    pub(super) fn busy(&self) -> bool {
        self.active.load(Ordering::SeqCst) > 0
    }

    async fn reserve(&self, stop: Option<&Arc<AtomicBool>>) -> Option<Reservation> {
        let stopped = async {
            match stop {
                Some(stop) => wait_for_worker_stop(stop).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(stopped);
        let permit = tokio::select! {
            biased;
            _ = &mut stopped => return None,
            permit = self.permits.clone().acquire_owned() => permit.ok()?,
        };
        // Execution capacity is independent of long-poll concurrency. One
        // poller refills spare slots without waking every idle lane for a task.
        let poll = tokio::select! {
            biased;
            _ = &mut stopped => return None,
            poll = self.polls.clone().acquire_owned() => poll.ok()?,
        };
        // Acquiring the semaphore can wake us before the stop waiter's timer.
        if stop.is_some_and(|stop| stop.load(Ordering::SeqCst)) {
            return None;
        }
        Some(Reservation {
            _permit: permit,
            marker: Arc::new(TaskSlotMarker {
                active: self.active.clone(),
                state: Mutex::new(SlotState::Polling),
                poll: Mutex::new(Some(poll)),
            }),
        })
    }
}

#[derive(Debug, PartialEq)]
enum SlotState {
    Polling,
    Active,
    Closed,
}

/// Only the reservation owns the permit. A retained callback Client cannot
/// keep a settled task's capacity occupied or reopen its slot.
#[derive(Debug)]
pub(super) struct TaskSlotMarker {
    active: Arc<AtomicUsize>,
    state: Mutex<SlotState>,
    poll: Mutex<Option<OwnedSemaphorePermit>>,
}

impl TaskSlotMarker {
    fn poll_completed(&self) {
        let poll = self
            .poll
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(poll);
    }

    pub(super) fn claimed(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if *state == SlotState::Polling {
            self.active.fetch_add(1, Ordering::SeqCst);
            *state = SlotState::Active;
        }
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if *state == SlotState::Active {
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
        *state = SlotState::Closed;
        self.poll_completed();
    }
}

impl Client {
    pub(super) fn release_worker_poll(&self) {
        if let Some(slot) = &self.worker_task_slot {
            slot.poll_completed();
        }
    }
}

struct Reservation {
    _permit: OwnedSemaphorePermit,
    marker: Arc<TaskSlotMarker>,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.marker.close();
    }
}

#[derive(Clone, Copy)]
enum TaskFamily {
    Workflow,
    Activity,
}

impl Worker {
    pub(super) async fn poll_workflow_once(&self) -> Result<ManagedPollOutcome> {
        let seen = self.registrations.current();
        let Some(slot) = self.workflow_capacity.reserve(self.run_stop.as_ref()).await else {
            return Ok(ManagedPollOutcome::Stop);
        };
        let mut worker = self.clone();
        worker.client.worker_task_slot = Some(slot.marker.clone());
        let validation = match self.update_validation_poll_slot() {
            Ok(validation) => validation,
            Err(error) => {
                let result = Err(error);
                self.stop_on_terminal_poll(&result, seen);
                return result;
            }
        };
        worker.client.update_validation_slot = validation.clone();
        let mut result = self
            .catch_task_panic(Box::pin(worker.poll_workflow_once_reserved()))
            .await;
        if let Some(task) = validation.and_then(|slot| slot.take()) {
            result = match result {
                // The multiplexed poll leased an update-validation task in
                // place of a workflow task; it runs under this reservation.
                Ok(ManagedPollOutcome::Idle) => {
                    worker.client.release_worker_poll();
                    Ok(worker.execute_update_validation_task(task).await)
                }
                other => {
                    tracing::warn!(
                        target: "durable_workflow::worker",
                        "an update validation task was leased by a poll that did not settle idle; its lease will expire"
                    );
                    other
                }
            };
        }
        self.stop_on_terminal_poll(&result, seen);
        result
    }

    pub(super) async fn poll_activity_once(&self) -> Result<ManagedPollOutcome> {
        let seen = self.registrations.current();
        let Some(slot) = self.activity_capacity.reserve(self.run_stop.as_ref()).await else {
            return Ok(ManagedPollOutcome::Stop);
        };
        let mut worker = self.clone();
        worker.client.worker_task_slot = Some(slot.marker.clone());
        let result = self
            .catch_task_panic(Box::pin(worker.poll_activity_once_reserved()))
            .await;
        self.stop_on_terminal_poll(&result, seen);
        result
    }

    pub(super) async fn poll_query(&self) -> Result<ManagedPollOutcome> {
        let Some(slot) = self.query_capacity.reserve(self.run_stop.as_ref()).await else {
            return Ok(ManagedPollOutcome::Idle);
        };
        let mut worker = self.clone();
        worker.client.worker_task_slot = Some(slot.marker.clone());
        self.catch_task_panic(Box::pin(worker.poll_query_once()))
            .await
    }

    fn stop_on_terminal_poll(&self, result: &Result<ManagedPollOutcome>, seen: u64) {
        let terminal = match result {
            Ok(ManagedPollOutcome::Stop) => true,
            // A transient the running worker outlives is not terminal.
            Err(error) => {
                !self.outlives(error)
                    && !(register_again::id_taken(error) && self.registrations.can_be_stale(seen))
            }
            Ok(_) => false,
        };
        if terminal {
            match result {
                Err(error) => self.keep_activities_after(error),
                // The Server drains this worker's build and wants no more polls.
                Ok(_) => self.finish_activities.store(true, Ordering::SeqCst),
            }
            if let Some(stop) = &self.run_stop {
                // Stop queued pollers before this reservation's drop wakes one.
                stop.store(true, Ordering::SeqCst);
            }
        }
    }

    pub(super) async fn poll_workflows_until_stopped(self, stop: Arc<AtomicBool>) -> Result<()> {
        self.poll_task_lanes(stop, TaskFamily::Workflow).await
    }

    pub(super) async fn poll_activities_until_stopped(self, stop: Arc<AtomicBool>) -> Result<()> {
        self.poll_task_lanes(stop, TaskFamily::Activity).await
    }

    async fn poll_task_lanes(self, stop: Arc<AtomicBool>, family: TaskFamily) -> Result<()> {
        let count = match family {
            TaskFamily::Workflow => self.max_concurrent_workflow_tasks,
            TaskFamily::Activity => self.max_concurrent_activity_tasks,
        };
        let mut lanes = FuturesUnordered::new();
        for _ in 0..count {
            let mut worker = self.clone();
            worker.lane_activity = Default::default();
            let stop = stop.clone();
            lanes.push(async move {
                let mut outage = crate::Outage::default();
                while !stop.load(Ordering::SeqCst) {
                    outage.registration = worker.registrations.current();
                    // Boxed like `run_once`: a lane's poll and settlement
                    // state stays off the stack of every lane's poll.
                    let poll = async {
                        match family {
                            TaskFamily::Workflow => Box::pin(worker.poll_workflow_once()).await,
                            TaskFamily::Activity => Box::pin(worker.poll_activity_once()).await,
                        }
                    };
                    tokio::pin!(poll);
                    let mut outcome = tokio::select! {
                        biased;
                        _ = worker.wait_for_poller_drain_end(&stop, matches!(family, TaskFamily::Activity)) => None,
                        outcome = &mut poll => Some(outcome),
                    };
                    // A finished activity still gets the time to report.
                    while outcome.is_none() && worker.stops_gracefully() {
                        let now = tokio::time::Instant::now();
                        let Some(deadline) = worker.report_deadline().filter(|at| *at > now) else {
                            break;
                        };
                        outcome = tokio::time::timeout_at(deadline, &mut poll).await.ok();
                    }
                    if let Some(error) = worker.undelivered_on_stop() {
                        return Err(error);
                    }
                    let Some(outcome) = outcome else {
                        if worker.stops_gracefully() {
                            worker.warn_interrupted_activity();
                        }
                        break;
                    };
                    worker.lane_activity.settled();
                    match outcome {
                        Ok(ManagedPollOutcome::Stop) => {
                            stop.store(true, Ordering::SeqCst);
                            break;
                        }
                        Err(error) => {
                            // Only an error about the worker itself stops it.
                            if !worker.outlive_transient(&error, &mut outage, &stop).await {
                                stop.store(true, Ordering::SeqCst);
                                return Err(outage.refused.take().unwrap_or(error));
                            }
                        }
                        _ => {
                            worker.log_server_back();
                            outage.reset();
                        }
                    }
                }
                Ok(())
            });
        }
        // Retain every claimed task through settlement before deregistration.
        let mut first_error = None;
        while let Some(result) = lanes.next().await {
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn empty_polls_do_not_consume_advertised_capacity_and_retained_clients_cannot_reopen_slots(
    ) {
        let capacity = TaskCapacity::new(1);
        let reservation = capacity.reserve(None).await.unwrap();
        assert_eq!(capacity.available(), 1, "a pending poll can receive work");
        assert!(
            tokio::time::timeout(Duration::from_millis(10), capacity.reserve(None))
                .await
                .is_err()
        );
        let retained = reservation.marker.clone();
        retained.claimed();
        retained.claimed();
        assert_eq!(capacity.available(), 0);
        drop(reservation);
        assert_eq!(capacity.available(), 1);
        retained.claimed();
        assert_eq!(
            capacity.available(),
            1,
            "a retained callback client is no longer an active claim"
        );
        assert!(capacity.reserve(None).await.is_some());
    }
}

//! The registered workers and the task queues of the client's namespace.

use crate::pagination::{query_path, read_page};
use crate::{path_segment, Client, RequestProtocol, Result, Value};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;

/// Which workers [`Client::list_workers`] reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerListOptions {
    pub task_queue: Option<String>,
    pub status: Option<String>,
    pub page_size: Option<u32>,
    pub next_page_token: Option<String>,
}

impl WorkerListOptions {
    pub fn new() -> Self {
        Self::default()
    }
    /// Only workers of this task queue.
    pub fn task_queue(mut self, value: impl Into<String>) -> Self {
        self.task_queue = Some(value.into());
        self
    }
    /// Only workers with this status, for example `active`. `stale` lists the
    /// ones whose heartbeats have stopped, which are left out otherwise.
    pub fn status(mut self, value: impl Into<String>) -> Self {
        self.status = Some(value.into());
        self
    }
    /// 1 to 100 workers per page. The Server's default is 100.
    pub fn page_size(mut self, value: u32) -> Self {
        self.page_size = Some(value);
        self
    }
    /// Go on where the page with this token ended.
    pub fn next_page_token(mut self, value: impl Into<String>) -> Self {
        self.next_page_token = Some(value.into());
        self
    }
}

/// One registered worker. Fields this release doesn't name are in `raw`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct WorkerDescription {
    pub worker_id: String,
    pub task_queue: String,
    /// The SDK language, such as `rust`.
    pub runtime: String,
    pub sdk_version: Option<String>,
    pub build_id: Option<String>,
    /// `active`, `draining` or, when its heartbeats have stopped, `stale`.
    pub status: String,
    #[serde(default, deserialize_with = "strings")]
    pub supported_workflow_types: Vec<String>,
    #[serde(default, deserialize_with = "strings")]
    pub supported_activity_types: Vec<String>,
    pub last_heartbeat_at: Option<String>,
    pub registered_at: Option<String>,
    #[serde(flatten)]
    pub raw: HashMap<String, Value>,
}

/// One page of [`Client::list_workers`]. `next_page_token` means that there
/// are more.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct WorkerListPage {
    pub workers: Vec<WorkerDescription>,
    pub next_page_token: Option<String>,
    #[serde(flatten)]
    pub raw: HashMap<String, Value>,
}

/// One task queue: how much waits in it, and who takes it. Fields this release
/// doesn't name are in `raw`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct TaskQueueDescription {
    pub name: String,
    /// The waiting and leased tasks, as the Server counts them.
    #[serde(default)]
    pub stats: Value,
    /// The workers that poll the queue. The list of all queues leaves them out.
    #[serde(default, deserialize_with = "values")]
    pub pollers: Vec<Value>,
    #[serde(flatten)]
    pub raw: HashMap<String, Value>,
}

/// One page of [`Client::list_task_queues`]. `next_page_token` means that
/// there are more.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct TaskQueueListPage {
    pub task_queues: Vec<TaskQueueDescription>,
    pub next_page_token: Option<String>,
    #[serde(flatten)]
    pub raw: HashMap<String, Value>,
}

fn strings<'de, D: Deserializer<'de>>(source: D) -> std::result::Result<Vec<String>, D::Error> {
    Ok(Option::deserialize(source)?.unwrap_or_default())
}

fn values<'de, D: Deserializer<'de>>(source: D) -> std::result::Result<Vec<Value>, D::Error> {
    Ok(Option::deserialize(source)?.unwrap_or_default())
}

impl Client {
    /// Read one page of the workers that are registered in the client's
    /// namespace, in the order of their IDs.
    ///
    /// ```no_run
    /// # async fn list(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
    /// use durable_workflow::WorkerListOptions;
    ///
    /// let page = client
    ///     .list_workers(WorkerListOptions::new().task_queue("orders"))
    ///     .await?;
    /// for worker in &page.workers {
    ///     println!("{} {}", worker.worker_id, worker.status);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_workers(&self, options: WorkerListOptions) -> Result<WorkerListPage> {
        let path = query_path(
            "/workers",
            [
                ("task_queue", options.task_queue),
                ("status", options.status),
                ("page_size", options.page_size.map(|size| size.to_string())),
                ("next_page_token", options.next_page_token),
            ],
        );
        read_page(self, &path).await
    }

    /// Read one registered worker. An unknown ID is an [`crate::Error::Http`]
    /// of status 404 and reason `worker_not_found`.
    pub async fn describe_worker(&self, worker_id: &str) -> Result<WorkerDescription> {
        self.read(&format!(
            "/workers/{}",
            path_segment("worker_id", worker_id)?
        ))
        .await
    }

    /// Read one page of the namespace's task queues, in the order of their
    /// names. `next_page_token` is `None` for the first page.
    pub async fn list_task_queues(
        &self,
        next_page_token: Option<&str>,
    ) -> Result<TaskQueueListPage> {
        let token = next_page_token.map(str::to_owned);
        read_page(
            self,
            &query_path("/task-queues", [("next_page_token", token)]),
        )
        .await
    }

    /// Read one task queue. The Server answers for any name, also for a queue
    /// that nothing has used yet.
    pub async fn describe_task_queue(&self, task_queue: &str) -> Result<TaskQueueDescription> {
        self.read(&format!(
            "/task-queues/{}",
            path_segment("task_queue", task_queue)?
        ))
        .await
    }

    async fn read<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.request_json(
            reqwest::Method::GET,
            path,
            RequestProtocol::ControlPlane,
            Option::<&Value>::None,
        )
        .await
    }
}

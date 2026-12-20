//! Open-run version usage: which open runs of a workflow type still depend on
//! versions of one change point below a proposed minimum (Native
//! `GET /api/workflow-version-usage`, Server 3.12.0 and later, control-plane
//! OpenAPI `getWorkflowVersionUsage`).
//!
//! The answer is checked against the query and against itself before it is
//! returned: a page whose identity, counts, order or continuation don't hold
//! together is refused rather than shown as a smaller cohort.

use serde_json::Value;

use crate::{Client, Error, RequestProtocol, Result};

/// The cluster capability that advertises the version-usage read.
pub const WORKFLOW_VERSION_USAGE_CAPABILITY: &str = "workflow_version_usage";

const MAX_WORKFLOW_TYPE_BYTES: usize = 255;
const MAX_CHANGE_ID_BYTES: usize = 1024;
const MAX_PAGE_SIZE: u32 = 200;
const DEFAULT_PAGE_SIZE: u32 = 50;

/// How an open run's recorded decision for one change point compares with a
/// proposed minimum version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum VersionUsageState {
    /// The run recorded a version below the minimum, so it still needs the
    /// branch for that version.
    Legacy,
    /// The run recorded the minimum or a later version.
    Current,
    /// The run has no usable decision. See
    /// [`VersionUsageRun::unknown_reason`]. An unknown run is never evidence
    /// that a branch is safe to remove.
    Unknown,
}

impl VersionUsageState {
    /// The wire value: `legacy`, `current` or `unknown`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Current => "current",
            Self::Unknown => "unknown",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "legacy" => Some(Self::Legacy),
            "current" => Some(Self::Current),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

/// Why a run's state is [`VersionUsageState::Unknown`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum VersionUsageUnknownReason {
    /// The run recorded no decision for the change point (`marker_absent`),
    /// even when its code is current.
    MarkerAbsent,
    /// The run's history is pruned, incomplete, unsupported or holds more
    /// than 1,000 marker events (`history_unavailable`).
    HistoryUnavailable,
    /// The run's decisions are malformed or conflict (`history_invalid`).
    HistoryInvalid,
}

impl VersionUsageUnknownReason {
    /// The wire value: `marker_absent`, `history_unavailable` or
    /// `history_invalid`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MarkerAbsent => "marker_absent",
            Self::HistoryUnavailable => "history_unavailable",
            Self::HistoryInvalid => "history_invalid",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "marker_absent" => Some(Self::MarkerAbsent),
            "history_unavailable" => Some(Self::HistoryUnavailable),
            "history_invalid" => Some(Self::HistoryInvalid),
            _ => None,
        }
    }
}

/// The open runs [`Client::workflow_version_usage`] reports.
///
/// ```
/// use durable_workflow::{VersionUsageOptions, VersionUsageState};
///
/// let options = VersionUsageOptions::new("orders.checkout", "add-fraud-check", 2)
///     .state(VersionUsageState::Legacy)
///     .page_size(100);
/// assert_eq!(options.min_version, 2);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct VersionUsageOptions {
    /// The exact workflow type, 1 to 255 bytes.
    pub workflow_type: String,
    /// The exact change ID passed to [`crate::WorkflowContext::get_version`],
    /// 1 to 1024 bytes.
    pub change_id: String,
    /// The proposed minimum supported version.
    pub min_version: i32,
    /// Keep only the runs in this state. `None` keeps every state. The counts
    /// always cover every state.
    pub state: Option<VersionUsageState>,
    /// The most runs a page holds, 1 to 200. `None` uses the Server's
    /// default of 50.
    pub page_size: Option<u32>,
    /// Continue from [`VersionUsagePage::next_page_token`], with the same
    /// workflow type, change ID, minimum and state. `None` reads the first
    /// page.
    pub next_page_token: Option<String>,
}

impl VersionUsageOptions {
    /// Report the open runs of `workflow_type` against `min_version` for
    /// `change_id`.
    pub fn new(
        workflow_type: impl Into<String>,
        change_id: impl Into<String>,
        min_version: i32,
    ) -> Self {
        Self {
            workflow_type: workflow_type.into(),
            change_id: change_id.into(),
            min_version,
            ..Self::default()
        }
    }

    /// Keep only the runs in `state`.
    pub fn state(mut self, state: VersionUsageState) -> Self {
        self.state = Some(state);
        self
    }

    /// Hold at most `page_size` runs per page, 1 to 200.
    pub fn page_size(mut self, page_size: u32) -> Self {
        self.page_size = Some(page_size);
        self
    }

    /// Continue from a previous page's token.
    pub fn next_page_token(mut self, token: impl Into<String>) -> Self {
        self.next_page_token = Some(token.into());
        self
    }

    fn validate(&self) -> Result<u32> {
        let invalid = |message: &str| Err(Error::InvalidVersionUsageOptions(message.to_string()));
        for (field, value, limit) in [
            (
                "workflow_type",
                &self.workflow_type,
                MAX_WORKFLOW_TYPE_BYTES,
            ),
            ("change_id", &self.change_id, MAX_CHANGE_ID_BYTES),
        ] {
            if value.trim().is_empty() || value.len() > limit {
                return Err(Error::InvalidVersionUsageOptions(format!(
                    "{field} must be 1 to {limit} bytes and not blank"
                )));
            }
        }
        let page_size = self.page_size.unwrap_or(DEFAULT_PAGE_SIZE);
        if !(1..=MAX_PAGE_SIZE).contains(&page_size) {
            return invalid("page_size must be from 1 to 200");
        }
        if self.next_page_token.as_deref() == Some("") {
            return invalid("next_page_token must not be empty");
        }
        Ok(page_size)
    }
}

/// How many open runs of the workflow type are in each state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct VersionUsageCounts {
    pub total: u64,
    pub legacy: u64,
    pub current: u64,
    pub unknown: u64,
}

/// One open run and its recorded decision for the change point.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct VersionUsageRun {
    pub workflow_id: String,
    pub run_id: String,
    /// `pending`, `running` or `waiting`.
    pub status: String,
    pub state: VersionUsageState,
    /// The version the run recorded, or `None` when the state is unknown.
    pub recorded_version: Option<i32>,
    /// Why the state is unknown, or `None` for legacy and current runs.
    pub unknown_reason: Option<VersionUsageUnknownReason>,
}

/// One page of a version-usage report.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct VersionUsagePage {
    /// The namespace the Server read, always the client's.
    pub namespace: String,
    /// Every open run of the workflow type, before the state filter. Each
    /// page reads its counts and runs from one snapshot; counts can change
    /// between pages.
    pub counts: VersionUsageCounts,
    /// This page's runs in ascending run-ID order.
    pub runs: Vec<VersionUsageRun>,
    /// The greatest run ID the report covers, fixed by the first page, or
    /// `None` when no open run matched.
    pub through_run_id: Option<String>,
    /// Pass to [`VersionUsageOptions::next_page_token`] for the next page;
    /// `None` on the last page.
    pub next_page_token: Option<String>,
}

impl Client {
    /// Report which open runs of a workflow type still recorded a version of
    /// one change point below a proposed minimum, so the branches for those
    /// versions can be removed once no run needs them.
    ///
    /// Each call reads one page; pass the page's
    /// [`VersionUsagePage::next_page_token`] in
    /// [`VersionUsageOptions::next_page_token`], with the same filters, for
    /// the next. The report is a live read, not a deployment fence: runs that
    /// start, close or record a decision between pages can change the counts
    /// and the pages. Keep a branch while any run is legacy or unknown.
    ///
    /// It needs a Server that advertises `workflow_version_usage`, such as
    /// Native 3.12.0 or later, and an operator or admin token. Options are
    /// checked first and return [`Error::InvalidVersionUsageOptions`]. Without
    /// the capability the call returns
    /// [`Error::WorkflowVersionUsageUnavailable`] after one discovery request.
    /// A Server refusal, such as `422` for a cursor that doesn't match the
    /// query, is an [`Error::Http`]. An answer that doesn't match the query,
    /// or whose counts, order or token don't hold together, returns
    /// [`Error::InvalidVersionUsageResponse`].
    ///
    /// ```no_run
    /// # async fn check(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
    /// use durable_workflow::VersionUsageOptions;
    ///
    /// let mut options = VersionUsageOptions::new("orders.checkout", "add-fraud-check", 2);
    /// loop {
    ///     let page = client.workflow_version_usage(options.clone()).await?;
    ///     for run in &page.runs {
    ///         println!("{} {:?} {:?}", run.workflow_id, run.state, run.recorded_version);
    ///     }
    ///     match page.next_page_token {
    ///         Some(token) => options = options.next_page_token(token),
    ///         None => break,
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn workflow_version_usage(
        &self,
        options: VersionUsageOptions,
    ) -> Result<VersionUsagePage> {
        let page_size = options.validate()?;
        let discovery = self.cluster_info().await?;
        if discovery["capabilities"][WORKFLOW_VERSION_USAGE_CAPABILITY] != Value::Bool(true) {
            return Err(Error::WorkflowVersionUsageUnavailable);
        }
        let mut url = reqwest::Url::parse("http://sdk.invalid/workflow-version-usage")
            .expect("static query serializer origin");
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("workflow_type", &options.workflow_type);
            query.append_pair("change_id", &options.change_id);
            query.append_pair("min_version", &options.min_version.to_string());
            if let Some(state) = options.state {
                query.append_pair("state", state.as_str());
            }
            query.append_pair("limit", &page_size.to_string());
            if let Some(token) = &options.next_page_token {
                query.append_pair("cursor", token);
            }
        }
        let path = format!(
            "/workflow-version-usage?{}",
            url.query().expect("version usage query")
        );
        let answer: Value = self
            .request_json(
                reqwest::Method::GET,
                &path,
                RequestProtocol::ControlPlane,
                Option::<&Value>::None,
            )
            .await?;
        read_page(&answer, &options, page_size, &self.namespace)
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidVersionUsageResponse(message.into())
}

fn count(value: &Value) -> Result<u64> {
    value
        .as_u64()
        .ok_or_else(|| invalid("counts must be non-negative integers"))
}

fn optional_text(value: &Value, field: &str) -> Result<Option<String>> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) if !text.is_empty() => Ok(Some(text.clone())),
        _ => Err(invalid(format!(
            "{field} must be a non-empty string or null"
        ))),
    }
}

fn version(value: &Value) -> Option<i32> {
    value.as_i64().and_then(|value| i32::try_from(value).ok())
}

/// Check one answer against the query and itself (control-plane OpenAPI
/// `getWorkflowVersionUsage` and Native's `version_usage.rs`).
pub(crate) fn read_page(
    answer: &Value,
    options: &VersionUsageOptions,
    page_size: u32,
    namespace: &str,
) -> Result<VersionUsagePage> {
    if answer["schema_version"] != 1 || answer["consistency"] != "live" {
        return Err(invalid("not a schema_version 1 live report"));
    }
    if answer["namespace"] != namespace
        || answer["workflow_type"] != options.workflow_type.as_str()
        || answer["change_id"] != options.change_id.as_str()
        || version(&answer["min_version"]) != Some(options.min_version)
        || answer["min_version"].as_i64() != Some(i64::from(options.min_version))
        || answer["limit"].as_u64() != Some(u64::from(page_size))
    {
        return Err(invalid(
            "the report doesn't match the client's namespace and the exact query",
        ));
    }
    let state = optional_text(&answer["state"], "state")?;
    if state.as_deref() != options.state.map(VersionUsageState::as_str) {
        return Err(invalid("the report's state filter doesn't match the query"));
    }
    let counts = &answer["counts"];
    let counts = VersionUsageCounts {
        total: count(&counts["total"])?,
        legacy: count(&counts["legacy"])?,
        current: count(&counts["current"])?,
        unknown: count(&counts["unknown"])?,
    };
    if counts
        .legacy
        .checked_add(counts.current)
        .and_then(|sum| sum.checked_add(counts.unknown))
        != Some(counts.total)
    {
        return Err(invalid("counts.total is not legacy + current + unknown"));
    }
    let runs = answer["runs"]
        .as_array()
        .ok_or_else(|| invalid("runs must be an array"))?;
    if answer["returned_count"].as_u64() != Some(runs.len() as u64)
        || runs.len() as u64 > u64::from(page_size)
    {
        return Err(invalid("returned_count doesn't match the page's runs"));
    }
    let has_more = answer["has_more"]
        .as_bool()
        .ok_or_else(|| invalid("has_more must be a boolean"))?;
    let next_page_token = optional_text(&answer["next_cursor"], "next_cursor")?;
    if has_more != next_page_token.is_some()
        || (has_more && (runs.is_empty() || next_page_token == options.next_page_token))
    {
        return Err(invalid(
            "has_more and next_cursor don't describe one continuation",
        ));
    }
    let through_run_id = optional_text(&answer["through_run_id"], "through_run_id")?;
    if through_run_id.is_none() && counts.total != 0 {
        return Err(invalid("through_run_id is missing for a non-empty cohort"));
    }
    let mut remaining = [counts.legacy, counts.current, counts.unknown];
    let mut previous: Option<String> = None;
    let mut page = Vec::with_capacity(runs.len());
    for entry in runs {
        let run = read_run(entry, options.min_version)?;
        if options.state.is_some_and(|state| state != run.state) {
            return Err(invalid("a run is outside the state filter"));
        }
        if previous
            .as_deref()
            .is_some_and(|previous| run.run_id.as_str() <= previous)
            || through_run_id
                .as_deref()
                .is_none_or(|through| run.run_id.as_str() > through)
        {
            return Err(invalid(
                "runs are not in ascending run-ID order within through_run_id",
            ));
        }
        let slot = match run.state {
            VersionUsageState::Legacy => &mut remaining[0],
            VersionUsageState::Current => &mut remaining[1],
            VersionUsageState::Unknown => &mut remaining[2],
        };
        *slot = slot
            .checked_sub(1)
            .ok_or_else(|| invalid("a page holds more runs in a state than its count"))?;
        previous = Some(run.run_id.clone());
        page.push(run);
    }
    Ok(VersionUsagePage {
        namespace: namespace.to_string(),
        counts,
        runs: page,
        through_run_id,
        next_page_token,
    })
}

fn read_run(entry: &Value, min_version: i32) -> Result<VersionUsageRun> {
    let text = |field: &str| {
        entry[field]
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_string)
            .ok_or_else(|| invalid(format!("a run's {field} must be a non-empty string")))
    };
    let status = text("status")?;
    if !matches!(status.as_str(), "pending" | "running" | "waiting") {
        return Err(invalid(
            "a run's status must be pending, running or waiting",
        ));
    }
    let state = entry["state"]
        .as_str()
        .and_then(VersionUsageState::parse)
        .ok_or_else(|| invalid("a run's state must be legacy, current or unknown"))?;
    let recorded_version = match &entry["recorded_version"] {
        Value::Null => None,
        value => Some(
            version(value)
                .ok_or_else(|| invalid("a run's recorded_version must be a 32-bit integer"))?,
        ),
    };
    let unknown_reason = match &entry["unknown_reason"] {
        Value::Null => None,
        Value::String(reason) => Some(
            VersionUsageUnknownReason::parse(reason)
                .ok_or_else(|| invalid("a run's unknown_reason is not one the contract names"))?,
        ),
        _ => return Err(invalid("a run's unknown_reason must be a string or null")),
    };
    let consistent = match (recorded_version, unknown_reason) {
        (None, Some(_)) => state == VersionUsageState::Unknown,
        (Some(recorded), None) => {
            (recorded < min_version) == (state == VersionUsageState::Legacy)
                && state != VersionUsageState::Unknown
        }
        _ => false,
    };
    if !consistent {
        return Err(invalid(
            "a run's state, recorded_version and unknown_reason disagree",
        ));
    }
    Ok(VersionUsageRun {
        workflow_id: text("instance_id")?,
        run_id: text("run_id")?,
        status,
        state,
        recorded_version,
        unknown_reason,
    })
}

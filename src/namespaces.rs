//! Namespace administration through the control plane's `/api/namespaces`
//! routes (.github#836).
//!
//! The names and semantics follow the Go, PHP and Python clients.
//! [`Client::list_namespaces`], [`Client::describe_namespace`],
//! [`Client::create_namespace`], [`Client::update_namespace`],
//! [`Client::set_namespace_external_storage`] and
//! [`Client::delete_namespace`] take the namespace to act on by name, which
//! needn't be the client's own.

use std::collections::BTreeMap;

use jiff::Timestamp;
use serde_json::{json, Map, Value};

use crate::{path_segment, Client, Error, RequestProtocol, Result};

const DEFAULT_RETENTION_DAYS: u32 = 30;
const MAX_NAME_BYTES: usize = 128;
const MAX_DESCRIPTION_CHARS: usize = 1000;
/// The Server's largest workflow timeout, 100 years of 365 days.
const MAX_TIMEOUT_SECONDS: u64 = 3_153_600_000;

const ACTIVITY_DEFAULT: &str = "default_activity_start_to_close_timeout_seconds";
const EXECUTION_MAXIMUM: &str = "max_workflow_execution_timeout_seconds";
const RUN_MAXIMUM: &str = "max_workflow_run_timeout_seconds";

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidNamespaceOptions(message.into())
}

fn invalid_response(message: impl Into<String>) -> Error {
    Error::InvalidNamespaceResponse(message.into())
}

/// How long a namespace keeps the history of closed runs.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NamespaceRetentionMode {
    /// A closed run's history is pruned after the namespace's
    /// `retention_days`.
    Bounded,
    /// History is kept until it is deleted explicitly. `retention_days` is
    /// `None`.
    Forever,
    /// A mode of a newer Server that this release doesn't name.
    Other(String),
}

impl NamespaceRetentionMode {
    /// The wire value.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Bounded => "bounded",
            Self::Forever => "forever",
            Self::Other(mode) => mode,
        }
    }

    fn from_wire(mode: &str) -> Self {
        match mode {
            "bounded" => Self::Bounded,
            "forever" => Self::Forever,
            other => Self::Other(other.to_string()),
        }
    }
}

/// The Server's configuration of one namespace. Fields this release doesn't
/// name are in `raw`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NamespaceDescription {
    /// The name, which the Server keeps in lower case.
    pub name: String,
    pub description: Option<String>,
    /// The status, such as `active`.
    pub status: String,
    /// Whether closed runs' history is pruned.
    pub retention_mode: NamespaceRetentionMode,
    /// How many days a closed run's history is kept, or `None` when it is
    /// kept forever.
    pub retention_days: Option<u32>,
    /// The start-to-close timeout the Server records for an activity that
    /// sets no start-to-close, schedule-to-close or heartbeat timeout.
    pub default_activity_start_to_close_timeout_seconds: Option<u64>,
    /// The longest workflow execution timeout. A start that omits the timeout
    /// gets it, and a longer request is shortened to it. `None` means no
    /// maximum.
    pub max_workflow_execution_timeout_seconds: Option<u64>,
    /// The same for the run timeout.
    pub max_workflow_run_timeout_seconds: Option<u64>,
    /// The external payload storage policy, or `None` when none is
    /// configured.
    pub external_payload_storage: Option<NamespaceExternalStorage>,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
    /// The Server's whole answer for this namespace.
    pub raw: Value,
}

/// A namespace's external payload storage policy.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NamespaceExternalStorage {
    /// The storage driver, such as `local`.
    pub driver: String,
    /// Whether new payloads can be stored externally.
    pub enabled: bool,
    /// The encoded size above which clients store a payload externally, or
    /// `None` when the policy sets none.
    pub threshold_bytes: Option<u64>,
    /// The driver's settings.
    pub config: BTreeMap<String, Value>,
}

fn string(value: &Value, field: &str) -> Result<Option<String>> {
    match &value[field] {
        Value::Null => Ok(None),
        Value::String(text) => Ok(Some(text.clone())),
        _ => Err(invalid_response(format!("{field} is not a string"))),
    }
}

fn required(value: &Value, field: &str) -> Result<String> {
    string(value, field)?
        .filter(|text| !text.is_empty())
        .ok_or_else(|| invalid_response(format!("{field} is missing")))
}

fn count(value: &Value, field: &str) -> Result<Option<u64>> {
    match &value[field] {
        Value::Null => Ok(None),
        number => number
            .as_u64()
            .map(Some)
            .ok_or_else(|| invalid_response(format!("{field} is not a whole number"))),
    }
}

fn time(value: &Value, field: &str) -> Result<Option<Timestamp>> {
    string(value, field)?
        .map(|text| {
            text.parse()
                .map_err(|_| invalid_response(format!("{field} is not a time")))
        })
        .transpose()
}

impl NamespaceExternalStorage {
    fn from_wire(policy: &Value) -> Result<Self> {
        Ok(Self {
            driver: required(policy, "driver")?,
            enabled: policy["enabled"]
                .as_bool()
                .ok_or_else(|| invalid_response("external storage enabled is not a boolean"))?,
            threshold_bytes: count(policy, "threshold_bytes")?,
            // PHP encodes an empty map as `[]`.
            config: policy["config"]
                .as_object()
                .map(|config| config.clone().into_iter().collect())
                .unwrap_or_default(),
        })
    }
}

impl NamespaceDescription {
    fn from_wire(answer: Value) -> Result<Self> {
        Ok(Self {
            name: required(&answer, "name")?,
            description: string(&answer, "description")?.filter(|text| !text.is_empty()),
            status: required(&answer, "status")?,
            retention_mode: NamespaceRetentionMode::from_wire(&required(
                &answer,
                "retention_mode",
            )?),
            retention_days: count(&answer, "retention_days")?
                .map(|days| {
                    u32::try_from(days)
                        .map_err(|_| invalid_response("retention_days is out of range"))
                })
                .transpose()?,
            default_activity_start_to_close_timeout_seconds: count(&answer, ACTIVITY_DEFAULT)?,
            max_workflow_execution_timeout_seconds: count(&answer, EXECUTION_MAXIMUM)?,
            max_workflow_run_timeout_seconds: count(&answer, RUN_MAXIMUM)?,
            external_payload_storage: match &answer["external_payload_storage"] {
                Value::Null => None,
                policy => Some(NamespaceExternalStorage::from_wire(policy)?),
            },
            created_at: time(&answer, "created_at")?,
            updated_at: time(&answer, "updated_at")?,
            raw: answer,
        })
    }
}

/// Options for [`Client::create_namespace`]. The default keeps closed runs'
/// history for 30 days and uses the Server's other defaults.
///
/// ```
/// use durable_workflow::CreateNamespaceOptions;
///
/// let options = CreateNamespaceOptions::new()
///     .description("Billing workflows")
///     .retention_days(90)
///     .max_workflow_run_timeout_seconds(86_400);
/// assert_eq!(options.retention_days, 90);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CreateNamespaceOptions {
    /// At most 1000 characters.
    pub description: Option<String>,
    /// How many days a closed run's history is kept, which the Server accepts
    /// from 1 to 365.
    pub retention_days: u32,
    /// The start-to-close timeout for an activity that sets no
    /// start-to-close, schedule-to-close or heartbeat timeout. `None` uses the
    /// Server's default of one hour.
    pub default_activity_start_to_close_timeout_seconds: Option<u64>,
    /// The longest workflow execution timeout, at most 3,153,600,000 seconds.
    /// `None` sets no maximum.
    pub max_workflow_execution_timeout_seconds: Option<u64>,
    /// The same for the run timeout.
    pub max_workflow_run_timeout_seconds: Option<u64>,
}

impl Default for CreateNamespaceOptions {
    fn default() -> Self {
        Self {
            description: None,
            retention_days: DEFAULT_RETENTION_DAYS,
            default_activity_start_to_close_timeout_seconds: None,
            max_workflow_execution_timeout_seconds: None,
            max_workflow_run_timeout_seconds: None,
        }
    }
}

impl CreateNamespaceOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn retention_days(mut self, days: u32) -> Self {
        self.retention_days = days;
        self
    }

    pub fn default_activity_start_to_close_timeout_seconds(mut self, seconds: u64) -> Self {
        self.default_activity_start_to_close_timeout_seconds = Some(seconds);
        self
    }

    pub fn max_workflow_execution_timeout_seconds(mut self, seconds: u64) -> Self {
        self.max_workflow_execution_timeout_seconds = Some(seconds);
        self
    }

    pub fn max_workflow_run_timeout_seconds(mut self, seconds: u64) -> Self {
        self.max_workflow_run_timeout_seconds = Some(seconds);
        self
    }
}

/// The settings [`Client::update_namespace`] changes; `None` fields stay as
/// they are. In the timeout fields, `Some(None)` resets the setting.
///
/// ```
/// use durable_workflow::NamespaceUpdate;
///
/// let update = NamespaceUpdate::new()
///     .retention_days(14)
///     .max_workflow_execution_timeout_seconds(7_200)
///     .clear_max_workflow_run_timeout();
/// assert_eq!(update.max_workflow_run_timeout_seconds, Some(None));
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct NamespaceUpdate {
    /// At most 1000 characters. An empty string empties the description.
    pub description: Option<String>,
    /// How many days a closed run's history is kept, which the Server accepts
    /// from 1 to 365. The next retention pass applies it, also to runs that
    /// have already closed.
    pub retention_days: Option<u32>,
    /// Applies to activities scheduled after the update.
    pub default_activity_start_to_close_timeout_seconds: Option<Option<u64>>,
    /// Applies to workflows started after the update.
    pub max_workflow_execution_timeout_seconds: Option<Option<u64>>,
    /// Applies to workflows started after the update.
    pub max_workflow_run_timeout_seconds: Option<Option<u64>>,
}

impl NamespaceUpdate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn retention_days(mut self, days: u32) -> Self {
        self.retention_days = Some(days);
        self
    }

    pub fn default_activity_start_to_close_timeout_seconds(mut self, seconds: u64) -> Self {
        self.default_activity_start_to_close_timeout_seconds = Some(Some(seconds));
        self
    }

    /// Restore the Server's default of one hour.
    pub fn reset_default_activity_start_to_close_timeout(mut self) -> Self {
        self.default_activity_start_to_close_timeout_seconds = Some(None);
        self
    }

    pub fn max_workflow_execution_timeout_seconds(mut self, seconds: u64) -> Self {
        self.max_workflow_execution_timeout_seconds = Some(Some(seconds));
        self
    }

    /// Remove the maximum execution timeout.
    pub fn clear_max_workflow_execution_timeout(mut self) -> Self {
        self.max_workflow_execution_timeout_seconds = Some(None);
        self
    }

    pub fn max_workflow_run_timeout_seconds(mut self, seconds: u64) -> Self {
        self.max_workflow_run_timeout_seconds = Some(Some(seconds));
        self
    }

    /// Remove the maximum run timeout.
    pub fn clear_max_workflow_run_timeout(mut self) -> Self {
        self.max_workflow_run_timeout_seconds = Some(None);
        self
    }

    /// The set fields as a request body.
    fn wire(&self) -> Result<Map<String, Value>> {
        let mut body = Map::new();
        if let Some(description) = &self.description {
            if description.chars().count() > MAX_DESCRIPTION_CHARS {
                return Err(invalid(
                    "a namespace description is at most 1000 characters",
                ));
            }
            body.insert("description".into(), json!(description));
        }
        if let Some(days) = self.retention_days {
            if days == 0 {
                return Err(invalid("namespace retention is at least 1 day"));
            }
            body.insert("retention_days".into(), json!(days));
        }
        for (field, setting, maximum) in [
            (
                ACTIVITY_DEFAULT,
                self.default_activity_start_to_close_timeout_seconds,
                u64::MAX,
            ),
            (
                EXECUTION_MAXIMUM,
                self.max_workflow_execution_timeout_seconds,
                MAX_TIMEOUT_SECONDS,
            ),
            (
                RUN_MAXIMUM,
                self.max_workflow_run_timeout_seconds,
                MAX_TIMEOUT_SECONDS,
            ),
        ] {
            let Some(seconds) = setting else { continue };
            if seconds == Some(0) {
                return Err(invalid(format!("{field} is at least 1")));
            }
            if seconds.is_some_and(|seconds| seconds > maximum) {
                return Err(invalid(format!("{field} is at most {maximum}")));
            }
            body.insert(field.into(), json!(seconds));
        }
        Ok(body)
    }
}

/// Options for [`Client::set_namespace_external_storage`].
///
/// ```
/// use durable_workflow::NamespaceExternalStorageOptions;
///
/// let options = NamespaceExternalStorageOptions::new("local").threshold_bytes(65_536);
/// assert!(options.enabled);
/// ```
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NamespaceExternalStorageOptions {
    /// The storage driver. Native Server stores payloads only with `local`.
    pub driver: String,
    /// `false` keeps the policy but stops new payloads from being stored.
    pub enabled: bool,
    /// The encoded size above which clients store a payload externally, at
    /// least 1.
    pub threshold_bytes: Option<u64>,
    /// The driver's settings; sent only when there is one. From the `local`
    /// driver's, Native Server keeps `uri`, a `file://` root on the Server's
    /// host. Without one it uses its default directory for the namespace.
    pub config: BTreeMap<String, Value>,
}

impl NamespaceExternalStorageOptions {
    /// An enabled policy for `driver`.
    pub fn new(driver: impl Into<String>) -> Self {
        Self {
            driver: driver.into(),
            enabled: true,
            threshold_bytes: None,
            config: BTreeMap::new(),
        }
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn threshold_bytes(mut self, bytes: u64) -> Self {
        self.threshold_bytes = Some(bytes);
        self
    }

    /// Add one driver setting, replacing an earlier value for the same key.
    pub fn config(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.config.insert(key.into(), value.into());
        self
    }
}

/// What [`Client::delete_namespace`] deleted.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NamespaceDeletion {
    /// The deleted namespace.
    pub name: String,
    /// The deleted records by kind. Kinds with none are absent.
    pub deleted: BTreeMap<String, u64>,
    /// The externally stored payloads still to delete.
    pub payload_cleanup: NamespacePayloadCleanup,
    /// The Server's whole answer.
    pub raw: Value,
}

/// A deleted namespace's stored payloads that the Server has yet to delete.
/// The namespace itself is gone, and the Server's payload cleanup passes retry
/// these deletions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct NamespacePayloadCleanup {
    /// Every payload still to delete.
    pub pending: u64,
    /// The pending ones whose last attempt failed.
    pub failed: u64,
    /// The pending ones that a backup hold delays.
    pub blocked: u64,
}

fn namespace_path(name: &str) -> Result<String> {
    if name.len() > MAX_NAME_BYTES
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(invalid(
            "a namespace name is 1 to 128 ASCII letters, digits, periods, underscores and hyphens",
        ));
    }
    Ok(format!("/namespaces/{}", path_segment("namespace", name)?))
}

impl Client {
    /// List the namespaces the client's credential can see, in the order they
    /// were created. A credential bound to one namespace sees only that one.
    /// The listing isn't paged.
    pub async fn list_namespaces(&self) -> Result<Vec<NamespaceDescription>> {
        let mut answer: Value = self
            .request_json(
                reqwest::Method::GET,
                "/namespaces",
                RequestProtocol::ControlPlane,
                Option::<&Value>::None,
            )
            .await?;
        let Value::Array(namespaces) = answer["namespaces"].take() else {
            return Err(invalid_response("the answer has no namespaces"));
        };
        namespaces
            .into_iter()
            .map(NamespaceDescription::from_wire)
            .collect()
    }

    /// The configuration of the namespace `name`, which needn't be the
    /// client's own. For an unknown one, [`Error::is_namespace_not_found`] is
    /// true.
    pub async fn describe_namespace(&self, name: &str) -> Result<NamespaceDescription> {
        let path = namespace_path(name)?;
        self.namespace(reqwest::Method::GET, &path, name, None)
            .await
    }

    /// Create the namespace `name`, of 1 to 128 ASCII letters, digits,
    /// periods, underscores and hyphens, and return its configuration. The
    /// Server keeps names in lower case. It needs an admin credential.
    ///
    /// For a name in use, [`Error::is_namespace_already_exists`] is true. The
    /// Server refuses an invalid setting, such as more than 365 retention
    /// days, with an [`Error::Http`] of status 422 and reason
    /// `invalid_namespace_definition`. One request is sent and not retried.
    ///
    /// ```no_run
    /// # async fn create(client: &durable_workflow::Client) -> durable_workflow::Result<()> {
    /// use durable_workflow::CreateNamespaceOptions;
    ///
    /// let billing = client
    ///     .create_namespace(
    ///         "billing",
    ///         CreateNamespaceOptions::new()
    ///             .description("Billing workflows")
    ///             .retention_days(90),
    ///     )
    ///     .await?;
    /// assert_eq!(billing.retention_days, Some(90));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_namespace(
        &self,
        name: &str,
        options: CreateNamespaceOptions,
    ) -> Result<NamespaceDescription> {
        namespace_path(name)?;
        let mut body = NamespaceUpdate {
            description: options.description,
            retention_days: Some(options.retention_days),
            default_activity_start_to_close_timeout_seconds: options
                .default_activity_start_to_close_timeout_seconds
                .map(Some),
            max_workflow_execution_timeout_seconds: options
                .max_workflow_execution_timeout_seconds
                .map(Some),
            max_workflow_run_timeout_seconds: options.max_workflow_run_timeout_seconds.map(Some),
        }
        .wire()?;
        body.insert("name".into(), json!(name));
        self.namespace(reqwest::Method::POST, "/namespaces", name, Some(body))
            .await
    }

    /// Change the settings set in `update` and return the namespace's new
    /// configuration. It needs an admin credential.
    ///
    /// For an unknown namespace, [`Error::is_namespace_not_found`] is true.
    /// The Server refuses an invalid setting with an [`Error::Http`] of status
    /// 422 and reason `invalid_namespace_definition`, which includes
    /// `retention_days` for a namespace that keeps its history
    /// [`NamespaceRetentionMode::Forever`].
    pub async fn update_namespace(
        &self,
        name: &str,
        update: NamespaceUpdate,
    ) -> Result<NamespaceDescription> {
        let path = namespace_path(name)?;
        let body = update.wire()?;
        self.namespace(reqwest::Method::PUT, &path, name, Some(body))
            .await
    }

    /// Replace the external payload storage policy of the namespace `name`
    /// and return the namespace's configuration. It needs an admin credential.
    /// Payloads already stored stay readable.
    ///
    /// The driver and its settings are sent as given. Native Server refuses a
    /// driver other than `local` with an [`Error::Http`] of status 422 and
    /// reason `development_external_storage_driver_unqualified`.
    pub async fn set_namespace_external_storage(
        &self,
        name: &str,
        options: NamespaceExternalStorageOptions,
    ) -> Result<NamespaceDescription> {
        let path = format!("{}/external-storage", namespace_path(name)?);
        if options.driver.is_empty() {
            return Err(invalid("namespace external storage requires a driver"));
        }
        let mut body = Map::new();
        body.insert("driver".into(), json!(options.driver));
        body.insert("enabled".into(), json!(options.enabled));
        if let Some(bytes) = options.threshold_bytes {
            if bytes == 0 {
                return Err(invalid(
                    "a namespace external storage threshold is at least 1 byte",
                ));
            }
            body.insert("threshold_bytes".into(), json!(bytes));
        }
        if !options.config.is_empty() {
            body.insert("config".into(), json!(options.config));
        }
        self.namespace(reqwest::Method::PUT, &path, name, Some(body))
            .await
    }

    /// Delete the namespace `name` with everything in it: its workflows, open
    /// or closed, their history, schedules, workers and stored payloads. It
    /// can't be undone. It needs an admin credential.
    ///
    /// The namespace is gone once this returns `Ok`, also when
    /// [`NamespaceDeletion::payload_cleanup`] reports stored payloads still to
    /// delete. For an unknown namespace, [`Error::is_namespace_not_found`] is
    /// true. One request is sent and not retried, so a call repeated after a
    /// lost response returns that error.
    pub async fn delete_namespace(&self, name: &str) -> Result<NamespaceDeletion> {
        let path = namespace_path(name)?;
        let answer: Value = self
            .request_json(
                reqwest::Method::DELETE,
                &path,
                RequestProtocol::ControlPlane,
                Option::<&Value>::None,
            )
            .await?;
        let deleted_name = required(&answer, "name")?;
        if !deleted_name.eq_ignore_ascii_case(name) || answer["status"] != "deleted" {
            return Err(invalid_response(
                "the answer doesn't confirm that the namespace was deleted",
            ));
        }
        let deleted = match &answer["deleted"] {
            Value::Object(kinds) => kinds
                .keys()
                .map(|kind| {
                    let deleted = count(&answer["deleted"], kind)?.unwrap_or(0);
                    Ok((kind.clone(), deleted))
                })
                .collect::<Result<_>>()?,
            Value::Null => BTreeMap::new(),
            // PHP encodes an empty map as `[]`.
            Value::Array(kinds) if kinds.is_empty() => BTreeMap::new(),
            _ => return Err(invalid_response("deleted is not a map of counts")),
        };
        let cleanup = &answer["external_payload_cleanup"];
        let payload_cleanup = NamespacePayloadCleanup {
            pending: count(cleanup, "pending")?.unwrap_or(0),
            failed: count(cleanup, "failed")?.unwrap_or(0),
            blocked: count(cleanup, "blocked")?.unwrap_or(0),
        };
        Ok(NamespaceDeletion {
            name: deleted_name,
            deleted,
            payload_cleanup,
            raw: answer,
        })
    }

    /// Send one request about the namespace `name` and read the configuration
    /// the Server answers with.
    async fn namespace(
        &self,
        method: reqwest::Method,
        path: &str,
        name: &str,
        body: Option<Map<String, Value>>,
    ) -> Result<NamespaceDescription> {
        let answer: Value = self
            .request_json(method, path, RequestProtocol::ControlPlane, body.as_ref())
            .await?;
        let namespace = NamespaceDescription::from_wire(answer)?;
        if !namespace.name.eq_ignore_ascii_case(name) {
            return Err(invalid_response("the answer names another namespace"));
        }
        Ok(namespace)
    }
}

impl Error {
    /// Whether the Server refused a namespace create because the name is in
    /// use (HTTP 409, `reason: "namespace_already_exists"`).
    pub fn is_namespace_already_exists(&self) -> bool {
        self.http_refusal(409, "namespace_already_exists")
    }

    /// Whether the Server found no namespace with that name (HTTP 404,
    /// `reason: "namespace_not_found"`).
    pub fn is_namespace_not_found(&self) -> bool {
        self.http_refusal(404, "namespace_not_found")
    }
}

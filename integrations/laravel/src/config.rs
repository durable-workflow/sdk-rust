use std::fmt;
use std::time::Duration;

use durable_workflow::{Client, ClientBuilder};
use laravel::config::Env;
use url::{Host, Url};

use crate::{Error, Result};

/// The default Server origin, for a local Server started with its defaults.
pub const DEFAULT_RUNTIME_URL: &str = "http://localhost:8080";
/// The default namespace.
pub const DEFAULT_NAMESPACE: &str = "default";
/// The default task queue for workflows started and polled through the integration.
pub const DEFAULT_TASK_QUEUE: &str = "default";
/// The default worker long-poll timeout. It bounds how long a stopping worker waits for its
/// current poll to return.
pub const DEFAULT_POLL_TIMEOUT_SECONDS: u64 = 5;
/// The largest worker long-poll timeout the integration accepts.
pub const MAX_POLL_TIMEOUT_SECONDS: u64 = 60;
pub(crate) const DEVELOPMENT_TOKEN: &str = "dev-token";

// The environment variables of each setting: the canonical name first, then its aliases in the
// order they're read. Every first-party Durable Workflow SDK and integration resolves these the
// same way (durable-workflow/.github#621).
const SERVER_URL_VARIABLES: &[&str] = &[
    "DURABLE_WORKFLOW_SERVER_URL",
    "DURABLE_WORKFLOW_RUNTIME_URL",
];
const NAMESPACE_VARIABLES: &[&str] = &[
    "DURABLE_WORKFLOW_NAMESPACE",
    "DURABLE_WORKFLOW_RUNTIME_NAMESPACE",
];
const TASK_QUEUE_VARIABLES: &[&str] = &["DURABLE_WORKFLOW_TASK_QUEUE"];
const SHARED_TOKEN_VARIABLES: &[&str] = &["DURABLE_WORKFLOW_AUTH_TOKEN", "DURABLE_WORKFLOW_TOKEN"];
const CLIENT_TOKEN_VARIABLES: &[&str] = &["DURABLE_WORKFLOW_CLIENT_TOKEN"];
const WORKER_TOKEN_VARIABLES: &[&str] = &["DURABLE_WORKFLOW_WORKER_TOKEN"];

/// The value of the first variable in `names` that is set. `Env::get` treats an empty value as
/// unset, so an empty canonical variable falls through to its aliases.
fn resolve(env: &Env, names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| env.get(name))
}

/// The `durable_workflow` config section.
///
/// [`DurableWorkflowServiceProvider`](crate::DurableWorkflowServiceProvider) sets it from the
/// environment. An application changes it in a config callback, which runs after the provider:
///
/// ```no_run
/// use durable_workflow_laravel::DurableWorkflowConfig;
///
/// laravel::Application::configure().with_config(|config, _env| {
///     config.section_mut::<DurableWorkflowConfig>().task_queue = "orders".to_owned();
/// });
/// ```
///
/// | Field | Variable, then accepted aliases in order | Default |
/// | --- | --- | --- |
/// | `runtime_url` | `DURABLE_WORKFLOW_SERVER_URL`, then `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
/// | `namespace` | `DURABLE_WORKFLOW_NAMESPACE`, then `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
/// | `task_queue` | `DURABLE_WORKFLOW_TASK_QUEUE` | `default` |
/// | `token` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
/// | `control_token` | `DURABLE_WORKFLOW_CLIENT_TOKEN` | none |
/// | `worker_token` | `DURABLE_WORKFLOW_WORKER_TOKEN` | none |
/// | `poll_timeout_seconds` | `DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS` | `5` (at most 60) |
/// | `request_timeout_seconds` | `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` | the SDK's 60 seconds |
/// | `worker_id` | `DURABLE_WORKFLOW_WORKER_ID` | an SDK-generated ID |
/// | `avro_json` | `DURABLE_WORKFLOW_AVRO_JSON` | `false` |
///
/// The first name in each row is canonical and is the name every Durable Workflow SDK and
/// integration reads. A canonical name wins over its aliases, and a variable that is empty (or
/// `null`, as Laravel reads it) counts as unset, so the next name is read. The worker's
/// credential resolves as `DURABLE_WORKFLOW_WORKER_TOKEN`, then `DURABLE_WORKFLOW_AUTH_TOKEN`,
/// then `DURABLE_WORKFLOW_TOKEN`; the client's as `DURABLE_WORKFLOW_CLIENT_TOKEN`, then the same
/// shared names. A config callback overrides every variable.
///
/// `runtime_url` is the Server origin or the complete Cloud namespace runtime URL, without
/// `/api`. `token` is a credential shared by both roles. Only `durable-workflow:work` receives
/// `worker_token`, so a web process can run without the worker credential; the worker uses
/// `worker_token` (or `token`) for task polling and `control_token` (or `token`) for control-plane
/// requests. The section's `Debug` output redacts every credential.
/// The application provider supplies the development credential in Laravel's
/// local environment for a loopback runtime when no credential is configured.
///
/// `avro_json` opts both clients and the worker in to Avro JSON payloads where the Server
/// advertises them, as the PHP package's `durable-workflow.avro_json` setting does. When it is
/// off, or the Server doesn't advertise them, every payload stays binary Avro.
///
/// The section is `#[non_exhaustive]`: start from [`Default`] or
/// [`from_env`](Self::from_env) and assign fields, so a later release can add a setting.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DurableWorkflowConfig {
    /// The Server origin or complete Cloud namespace runtime URL.
    pub runtime_url: String,
    /// The namespace that workflows run in.
    pub namespace: String,
    /// The task queue that `start` uses and `durable-workflow:work` polls by default.
    pub task_queue: String,
    /// A credential shared by the application client and the worker.
    pub token: Option<String>,
    /// The application client's control-plane credential.
    pub control_token: Option<String>,
    /// The worker's credential.
    pub worker_token: Option<String>,
    /// The worker's long-poll timeout, from 0 to 60 seconds.
    pub poll_timeout_seconds: u64,
    /// The per-request timeout of SDK requests, or `None` for the SDK default.
    pub request_timeout_seconds: Option<u64>,
    /// The worker ID reported to the Server, or `None` for an SDK-generated ID.
    pub worker_id: Option<String>,
    /// Whether the clients and the worker ask for Avro JSON payloads where the Server
    /// advertises them.
    pub avro_json: bool,
}

impl Default for DurableWorkflowConfig {
    fn default() -> Self {
        Self {
            runtime_url: DEFAULT_RUNTIME_URL.to_owned(),
            namespace: DEFAULT_NAMESPACE.to_owned(),
            task_queue: DEFAULT_TASK_QUEUE.to_owned(),
            token: None,
            control_token: None,
            worker_token: None,
            poll_timeout_seconds: DEFAULT_POLL_TIMEOUT_SECONDS,
            request_timeout_seconds: None,
            worker_id: None,
            avro_json: false,
        }
    }
}

impl DurableWorkflowConfig {
    pub(crate) fn has_credentials(&self) -> bool {
        self.token.is_some() || self.control_token.is_some() || self.worker_token.is_some()
    }

    pub(crate) fn parsed_runtime_url(&self) -> Option<Url> {
        Url::parse(self.runtime_url.trim()).ok()
    }

    pub(crate) fn allows_development_credential(&self) -> bool {
        !self.has_credentials()
            && self.parsed_runtime_url().is_some_and(|url| {
                is_loopback(&url) && url.username().is_empty() && url.password().is_none()
            })
    }

    /// Read the section from the environment, starting from the defaults.
    ///
    /// A variable set to a value that doesn't parse keeps the default, and Laravel refuses to
    /// start with an error that names the variable.
    #[must_use]
    pub fn from_env(env: &Env) -> Self {
        let defaults = Self::default();
        Self {
            runtime_url: resolve(env, SERVER_URL_VARIABLES).unwrap_or(defaults.runtime_url),
            namespace: resolve(env, NAMESPACE_VARIABLES).unwrap_or(defaults.namespace),
            task_queue: resolve(env, TASK_QUEUE_VARIABLES).unwrap_or(defaults.task_queue),
            token: resolve(env, SHARED_TOKEN_VARIABLES),
            control_token: resolve(env, CLIENT_TOKEN_VARIABLES),
            worker_token: resolve(env, WORKER_TOKEN_VARIABLES),
            poll_timeout_seconds: env
                .get("DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS")
                .unwrap_or(defaults.poll_timeout_seconds),
            request_timeout_seconds: env.get("DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS"),
            worker_id: env.get("DURABLE_WORKFLOW_WORKER_ID"),
            avro_json: env
                .get("DURABLE_WORKFLOW_AVRO_JSON")
                .unwrap_or(defaults.avro_json),
        }
    }

    /// Check the settings that the SDK doesn't check when it builds a client.
    ///
    /// # Errors
    ///
    /// Fails when the runtime URL, namespace or task queue is empty, when the runtime URL isn't
    /// an `http` or `https` URL, when the poll timeout is above 60 seconds, or when the request
    /// timeout is zero.
    pub fn validate(&self) -> Result<()> {
        let runtime_url = self.runtime_url.trim();
        if !(runtime_url.starts_with("http://") || runtime_url.starts_with("https://")) {
            return Err(Error::Config(
                "runtime_url must be an http or https URL; set DURABLE_WORKFLOW_SERVER_URL to the Server origin or complete Cloud namespace runtime URL".to_owned(),
            ));
        }
        for (name, value) in [
            ("namespace", &self.namespace),
            ("task_queue", &self.task_queue),
        ] {
            if value.trim().is_empty() {
                return Err(Error::Config(format!("{name} must not be empty")));
            }
        }
        validate_poll_timeout(self.poll_timeout_seconds)?;
        if self.request_timeout_seconds == Some(0) {
            return Err(Error::Config(
                "request_timeout_seconds must be at least 1".to_owned(),
            ));
        }
        Ok(())
    }

    /// Build the application's client: the shared token and the control token, never the worker
    /// token.
    ///
    /// # Errors
    ///
    /// Fails when the configuration is invalid, or when the SDK refuses the URL or a credential.
    pub fn client(&self) -> Result<Client> {
        Ok(self.builder()?.build()?)
    }

    /// Build the worker's client: the shared token, the worker token and the control token.
    ///
    /// # Errors
    ///
    /// Fails when the configuration is invalid, or when the SDK refuses the URL or a credential.
    pub fn worker_client(&self) -> Result<Client> {
        Ok(self
            .builder()?
            .worker_token(self.worker_token.clone())
            .build()?)
    }

    fn builder(&self) -> Result<ClientBuilder> {
        self.validate()?;
        let builder = Client::builder(self.runtime_url.trim())
            .namespace(self.namespace.clone())
            .token(self.token.clone())
            .control_token(self.control_token.clone())
            .avro_json(self.avro_json);
        Ok(match self.request_timeout_seconds {
            Some(seconds) => builder.timeout(Duration::from_secs(seconds)),
            None => builder,
        })
    }
}

pub(crate) fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain("localhost")) => true,
        Some(Host::Ipv4(host)) => host == std::net::Ipv4Addr::LOCALHOST,
        Some(Host::Ipv6(host)) => host == std::net::Ipv6Addr::LOCALHOST,
        _ => false,
    }
}

pub(crate) fn validate_poll_timeout(seconds: u64) -> Result<()> {
    if seconds > MAX_POLL_TIMEOUT_SECONDS {
        return Err(Error::Config(format!(
            "poll_timeout_seconds must be between 0 and {MAX_POLL_TIMEOUT_SECONDS}"
        )));
    }
    Ok(())
}

fn redacted(value: Option<&String>) -> Option<&'static str> {
    value.map(|_| "<redacted>")
}

impl fmt::Debug for DurableWorkflowConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableWorkflowConfig")
            .field("runtime_url", &self.runtime_url)
            .field("namespace", &self.namespace)
            .field("task_queue", &self.task_queue)
            .field("token", &redacted(self.token.as_ref()))
            .field("control_token", &redacted(self.control_token.as_ref()))
            .field("worker_token", &redacted(self.worker_token.as_ref()))
            .field("poll_timeout_seconds", &self.poll_timeout_seconds)
            .field("request_timeout_seconds", &self.request_timeout_seconds)
            .field("worker_id", &self.worker_id)
            .field("avro_json", &self.avro_json)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl DurableWorkflowConfig {
        /// The credential the application client sends, as `ClientBuilder` chooses it.
        fn client_credential(&self) -> Option<&str> {
            self.control_token.as_deref().or(self.token.as_deref())
        }

        /// The credential the worker polls with, as `ClientBuilder` chooses it.
        fn worker_credential(&self) -> Option<&str> {
            self.worker_token.as_deref().or(self.token.as_deref())
        }
    }

    #[test]
    fn development_default_requires_a_loopback_runtime_and_no_explicit_credential() {
        for runtime_url in [
            "http://localhost:8080",
            "http://127.0.0.1:8080",
            "http://[::1]:8080",
        ] {
            let mut config = DurableWorkflowConfig {
                runtime_url: runtime_url.to_owned(),
                ..DurableWorkflowConfig::default()
            };
            assert!(config.allows_development_credential());
            config.control_token = Some("configured".to_owned());
            assert!(!config.allows_development_credential());
        }
        for runtime_url in [
            "https://example.com",
            "http://localhost.example.com",
            "http://localhost@example.com",
            "http://127.0.0.2:8080",
            "http://someone@localhost",
        ] {
            let config = DurableWorkflowConfig {
                runtime_url: runtime_url.to_owned(),
                ..DurableWorkflowConfig::default()
            };
            assert!(!config.allows_development_credential());
        }
    }

    fn from_env(vars: &[(&str, &str)]) -> DurableWorkflowConfig {
        DurableWorkflowConfig::from_env(&Env::from_iter(vars.iter().copied()))
    }

    #[test]
    fn reads_the_environment_with_fallbacks_and_defaults() {
        let config = from_env(&[
            ("DURABLE_WORKFLOW_SERVER_URL", "https://runtime.example"),
            ("DURABLE_WORKFLOW_RUNTIME_NAMESPACE", "orders"),
            ("DURABLE_WORKFLOW_CLIENT_TOKEN", "control-secret"),
            ("DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS", "2"),
        ]);
        assert_eq!(config.runtime_url, "https://runtime.example");
        assert_eq!(config.namespace, "orders");
        assert_eq!(config.task_queue, DEFAULT_TASK_QUEUE);
        assert_eq!(config.control_token.as_deref(), Some("control-secret"));
        assert_eq!(config.token, None);
        assert_eq!(config.poll_timeout_seconds, 2);
        assert_eq!(from_env(&[]), DurableWorkflowConfig::default());
    }

    /// `DURABLE_WORKFLOW_AVRO_JSON` reaches both clients, with the PHP package's default of off.
    #[test]
    fn avro_json_reads_the_environment_and_reaches_both_clients() {
        let enabled_in = |client: &Client| format!("{client:?}").contains("avro_json: true");
        let off = from_env(&[("DURABLE_WORKFLOW_SERVER_URL", "https://runtime.example")]);
        assert!(!off.avro_json);
        assert!(!enabled_in(&off.client().unwrap()));
        assert!(!enabled_in(&off.worker_client().unwrap()));
        for value in ["true", "1", "(true)"] {
            let on = from_env(&[
                ("DURABLE_WORKFLOW_SERVER_URL", "https://runtime.example"),
                ("DURABLE_WORKFLOW_AVRO_JSON", value),
            ]);
            assert!(on.avro_json, "{value}");
            assert!(enabled_in(&on.client().unwrap()));
            assert!(enabled_in(&on.worker_client().unwrap()));
            assert!(format!("{on:?}").contains("avro_json: true"));
        }
        assert!(!from_env(&[("DURABLE_WORKFLOW_AVRO_JSON", "false")]).avro_json);
    }

    /// Each setting reads its canonical name, then each alias in order, then the default.
    #[test]
    fn canonical_names_win_over_aliases_in_order() {
        type Read = fn(&DurableWorkflowConfig) -> Option<&str>;
        let cases: [(&[&str], Read); 6] = [
            (
                &[
                    "DURABLE_WORKFLOW_SERVER_URL",
                    "DURABLE_WORKFLOW_RUNTIME_URL",
                ],
                |config| Some(&config.runtime_url),
            ),
            (
                &[
                    "DURABLE_WORKFLOW_NAMESPACE",
                    "DURABLE_WORKFLOW_RUNTIME_NAMESPACE",
                ],
                |config| Some(&config.namespace),
            ),
            (&["DURABLE_WORKFLOW_TASK_QUEUE"], |config| {
                Some(&config.task_queue)
            }),
            (
                &["DURABLE_WORKFLOW_AUTH_TOKEN", "DURABLE_WORKFLOW_TOKEN"],
                |config| config.token.as_deref(),
            ),
            (&["DURABLE_WORKFLOW_CLIENT_TOKEN"], |config| {
                config.control_token.as_deref()
            }),
            (&["DURABLE_WORKFLOW_WORKER_TOKEN"], |config| {
                config.worker_token.as_deref()
            }),
        ];
        for (names, read) in cases {
            for (position, name) in names.iter().enumerate() {
                // This name and every later alias are set; only earlier names are unset or empty.
                let values: Vec<String> = names
                    .iter()
                    .map(|other| format!("http://{}.example", other.to_lowercase()))
                    .collect();
                let set: Vec<(&str, &str)> = names
                    .iter()
                    .zip(&values)
                    .skip(position)
                    .map(|(other, value)| (*other, value.as_str()))
                    .collect();
                assert_eq!(
                    read(&from_env(&set)),
                    Some(values[position].as_str()),
                    "{name}"
                );

                let mut with_empty = set.clone();
                with_empty.extend(names[..position].iter().map(|earlier| (*earlier, "")));
                assert_eq!(
                    read(&from_env(&with_empty)),
                    Some(values[position].as_str()),
                    "{name} after empty earlier names"
                );
            }
            let empty: Vec<(&str, &str)> = names.iter().map(|name| (*name, "")).collect();
            assert_eq!(
                read(&from_env(&empty)),
                read(&DurableWorkflowConfig::default()),
                "every name of {names:?} empty"
            );
        }
    }

    #[test]
    fn the_canonical_server_url_wins_over_the_runtime_url_alias() {
        let config = from_env(&[
            ("DURABLE_WORKFLOW_SERVER_URL", "http://127.0.0.1:9000"),
            ("DURABLE_WORKFLOW_RUNTIME_URL", "https://alias.example"),
        ]);
        assert_eq!(config.runtime_url, "http://127.0.0.1:9000");
        let config = from_env(&[
            ("DURABLE_WORKFLOW_SERVER_URL", ""),
            ("DURABLE_WORKFLOW_RUNTIME_URL", "https://alias.example"),
        ]);
        assert_eq!(config.runtime_url, "https://alias.example");
    }

    /// The role-specific tokens override the shared token, which comes from
    /// `DURABLE_WORKFLOW_AUTH_TOKEN` and then `DURABLE_WORKFLOW_TOKEN`.
    #[test]
    fn role_specific_tokens_win_over_the_shared_token() {
        let shared = [
            ("DURABLE_WORKFLOW_AUTH_TOKEN", "auth-secret"),
            ("DURABLE_WORKFLOW_TOKEN", "legacy-secret"),
        ];
        let config = from_env(&shared);
        assert_eq!(config.token.as_deref(), Some("auth-secret"));
        assert_eq!(config.client_credential(), Some("auth-secret"));
        assert_eq!(config.worker_credential(), Some("auth-secret"));

        let legacy = from_env(&[
            ("DURABLE_WORKFLOW_AUTH_TOKEN", ""),
            ("DURABLE_WORKFLOW_TOKEN", "legacy-secret"),
        ]);
        assert_eq!(legacy.client_credential(), Some("legacy-secret"));
        assert_eq!(legacy.worker_credential(), Some("legacy-secret"));

        let mut roles = shared.to_vec();
        roles.extend([
            ("DURABLE_WORKFLOW_CLIENT_TOKEN", "client-secret"),
            ("DURABLE_WORKFLOW_WORKER_TOKEN", "worker-secret"),
        ]);
        let config = from_env(&roles);
        assert_eq!(config.client_credential(), Some("client-secret"));
        assert_eq!(config.worker_credential(), Some("worker-secret"));

        let empty_roles = from_env(&[
            ("DURABLE_WORKFLOW_CLIENT_TOKEN", ""),
            ("DURABLE_WORKFLOW_WORKER_TOKEN", ""),
            ("DURABLE_WORKFLOW_TOKEN", "legacy-secret"),
        ]);
        assert_eq!(empty_roles.control_token, None);
        assert_eq!(empty_roles.worker_token, None);
        assert_eq!(empty_roles.client_credential(), Some("legacy-secret"));
        assert_eq!(empty_roles.worker_credential(), Some("legacy-secret"));
    }

    #[test]
    fn debug_output_redacts_every_credential() {
        let config = DurableWorkflowConfig {
            token: Some("shared-secret".to_owned()),
            control_token: Some("control-secret".to_owned()),
            worker_token: Some("worker-secret".to_owned()),
            ..DurableWorkflowConfig::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("secret"), "{debug}");
        assert_eq!(debug.matches("<redacted>").count(), 3, "{debug}");
    }

    #[test]
    fn validation_refuses_unusable_settings() {
        let valid = DurableWorkflowConfig::default();
        valid.validate().unwrap();
        for (config, message) in [
            (
                DurableWorkflowConfig {
                    runtime_url: "localhost:8080".into(),
                    ..valid.clone()
                },
                "http or https",
            ),
            (
                DurableWorkflowConfig {
                    task_queue: " ".into(),
                    ..valid.clone()
                },
                "task_queue",
            ),
            (
                DurableWorkflowConfig {
                    namespace: String::new(),
                    ..valid.clone()
                },
                "namespace",
            ),
            (
                DurableWorkflowConfig {
                    poll_timeout_seconds: 61,
                    ..valid.clone()
                },
                "between 0 and 60",
            ),
            (
                DurableWorkflowConfig {
                    request_timeout_seconds: Some(0),
                    ..valid.clone()
                },
                "at least 1",
            ),
        ] {
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn clients_refuse_invalid_credentials_before_any_request() {
        let config = DurableWorkflowConfig {
            token: Some("line\nbreak".to_owned()),
            ..DurableWorkflowConfig::default()
        };
        assert!(matches!(config.client(), Err(Error::Sdk(_))));
        assert!(matches!(config.worker_client(), Err(Error::Sdk(_))));
    }
}

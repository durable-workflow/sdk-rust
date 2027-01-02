//! The oldest Server this SDK works with.
//!
//! A worker checks it once, when it starts, and then uses everything that this
//! Server has.

use super::*;

pub(super) const MINIMUM: &str = "3.84.0";

fn numbers(version: &str) -> Option<[u64; 3]> {
    let release = version.split(['-', '+']).next()?;
    let mut parts = release.split('.').map(|part| {
        part.bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| part.parse().ok())
            .flatten()
    });
    let found = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some(found)
}

/// What to tell the user if the Server is too old. One built from source is
/// 0.0.0 and passes.
fn problem(info: &Value, base_url: &str) -> Option<String> {
    let needs = format!(
        "This SDK needs Durable Workflow Server {MINIMUM} or later. The Server at {base_url}"
    );
    let version = info["version"].as_str().unwrap_or_default();
    match numbers(version) {
        None => Some(format!("{needs} didn't say which version it is.")),
        Some(found) if found == [0, 0, 0] || Some(found) >= numbers(MINIMUM) => None,
        Some(_) => Some(format!("{needs} is {version}.")),
    }
}

impl Client {
    /// Read the Server's version with the worker's credential, and refuse one
    /// that is too old. The payload policy is known from then on, so the first
    /// report doesn't have to ask for it.
    pub(super) async fn check_server_version(&self) -> Result<()> {
        let info: Value = self
            .request_json_unresolved_with_timeout::<Value, Value>(
                reqwest::Method::GET,
                "/cluster/info",
                RequestProtocol::DefaultWorker,
                None,
                Duration::from_secs(5),
            )
            .await?;
        match problem(&info, &self.base_url) {
            Some(problem) => Err(Error::UnsupportedServer(problem)),
            None => {
                // If the policy can't be read, the first report that needs it says why.
                let _ = self.keep_payload_policy(&info, RequestProtocol::DefaultWorker);
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "http://localhost:8080";

    #[test]
    fn an_older_server_is_named_with_its_version() {
        for version in [
            "3.83.0",
            "3.77.1",
            "3.83.12",
            "2.99.0",
            "3.9.0",
            "3.83.0-rc.1",
        ] {
            assert_eq!(
                problem(&json!({"version": version}), URL).unwrap(),
                format!("This SDK needs Durable Workflow Server 3.84.0 or later. The Server at http://localhost:8080 is {version}.")
            );
        }
    }

    #[test]
    fn a_newer_server_and_one_built_from_source_pass() {
        for version in [
            "3.84.0",
            "3.85.0",
            "3.100.0",
            "4.0.0",
            "3.84.0+build",
            "0.0.0",
        ] {
            assert_eq!(
                problem(&json!({"version": version}), URL),
                None,
                "{version}"
            );
        }
    }

    #[test]
    fn a_server_without_a_readable_version_is_refused() {
        for info in [
            json!({}),
            json!({"version": null}),
            json!({"version": 3}),
            json!({"version": "latest"}),
            json!({"version": "3.83"}),
            json!({"version": "3.84.0.1"}),
            json!({"version": "+3.84.0"}),
        ] {
            assert_eq!(
                problem(&info, URL).unwrap(),
                "This SDK needs Durable Workflow Server 3.84.0 or later. The Server at http://localhost:8080 didn't say which version it is.",
                "{info}"
            );
        }
    }
}

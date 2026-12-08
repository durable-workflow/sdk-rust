//! A lease owner and attempt are visible to other workers, so a Server that
//! advertises `lease_registration_token` also verifies the owner's current
//! registration token on lease requests. The client keeps each registered
//! worker's token and attaches it to that worker's lease requests only.
use serde_json::Value;

use crate::Client;

/// The worker capability, and the Server capability that advertises support.
pub(crate) const CAPABILITY: &str = "lease_registration_token";

/// Whether `path` is a worker lease request whose body names `lease_owner`.
pub(crate) fn is_lease_request(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/worker/") else {
        return false;
    };
    let Some((kind, rest)) = rest.split_once('/') else {
        return false;
    };
    if !matches!(
        kind,
        "workflow-tasks" | "activity-tasks" | "query-tasks" | "update-validation-tasks"
    ) {
        return false;
    }
    let Some((task, action)) = rest.split_once('/') else {
        return false;
    };
    !task.is_empty()
        && matches!(
            action,
            "complete"
                | "fail"
                | "heartbeat"
                | "history"
                | "deliver-cancellation"
                | "cancellation-scopes/open"
                | "cancellation-scopes/prepare"
                | "cancellation-scopes/deliver"
                | "cancellation-scopes/checkpoint"
                | "renew-lease"
                | "acknowledge-cancellation"
                | "continuation/history"
                | "continuation/complete"
                | "approve"
                | "reject"
        )
}

/// Whether `method path` is a worker request whose body names `worker_id`:
/// the fleet heartbeat and worker-session create, heartbeat and close.
pub(crate) fn is_worker_request(method: &reqwest::Method, path: &str) -> bool {
    let session = path.strip_prefix("/worker/sessions/");
    match *method {
        reqwest::Method::POST => {
            path == "/worker/heartbeat"
                || path == "/worker/sessions"
                || session
                    .and_then(|rest| rest.strip_suffix("/heartbeat"))
                    .is_some_and(|id| !id.is_empty() && !id.contains('/'))
        }
        reqwest::Method::DELETE => session.is_some_and(|id| !id.is_empty() && !id.contains('/')),
        _ => false,
    }
}

fn advertised(response: &Value) -> bool {
    let descriptor = &response["server_capabilities"][CAPABILITY];
    descriptor["supported"].as_bool() == Some(true)
        && descriptor["field"].as_str() == Some("registration_token")
}

fn valid_token(token: &str) -> bool {
    token.len() == 32
        && token
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

impl Client {
    /// Keeps `worker_id`'s registration token when its registration
    /// acknowledged Server support, and forgets any older one otherwise.
    pub(crate) fn remember_lease_registration_token(&self, worker_id: &str, response: &Value) {
        let token = response["registration_token"]
            .as_str()
            .filter(|token| valid_token(token))
            .filter(|_| {
                response["registered"] == true && response["worker_id"].as_str() == Some(worker_id)
            })
            .filter(|_| advertised(response));
        if let Ok(mut tokens) = self.lease_registration_tokens.lock() {
            match token {
                Some(token) => {
                    tokens.insert(worker_id.to_owned(), token.to_owned());
                }
                None => {
                    tokens.remove(worker_id);
                }
            }
        }
    }

    /// `worker_id`'s current registration token, if its registration
    /// acknowledged Server support.
    pub(crate) fn lease_registration_token(&self, worker_id: &str) -> Option<String> {
        self.lease_registration_tokens
            .lock()
            .ok()
            .and_then(|tokens| tokens.get(worker_id).cloned())
    }

    /// Forgets `worker_id`'s registration token after it deregistered.
    pub(crate) fn forget_lease_registration_token(&self, worker_id: &str) {
        if let Ok(mut tokens) = self.lease_registration_tokens.lock() {
            tokens.remove(worker_id);
        }
    }

    /// Adds the owning worker's registration token to a lease or worker
    /// request body that does not already carry one.
    pub(crate) fn attach_lease_credential(
        &self,
        method: &reqwest::Method,
        path: &str,
        body: &mut Value,
    ) {
        let Some(fields) = body.as_object() else {
            return;
        };
        if fields.contains_key("registration_token") {
            return;
        }
        let owner = if *method == reqwest::Method::POST && is_lease_request(path) {
            fields.get("lease_owner")
        } else if is_worker_request(method, path) {
            fields.get("worker_id")
        } else {
            return;
        };
        let Some(owner) = owner.and_then(Value::as_str) else {
            return;
        };
        let token = self
            .lease_registration_tokens
            .lock()
            .ok()
            .and_then(|tokens| tokens.get(owner).cloned());
        if let Some(token) = token {
            body["registration_token"] = Value::String(token);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_lease_requests_carry_the_token() {
        for path in [
            "/worker/workflow-tasks/t/complete",
            "/worker/workflow-tasks/t/history",
            "/worker/workflow-tasks/t/cancellation-scopes/checkpoint",
            "/worker/activity-tasks/t/renew-lease",
            "/worker/activity-tasks/t/continuation/history",
            "/worker/activity-tasks/t/continuation/complete",
            "/worker/query-tasks/q/fail",
            "/worker/update-validation-tasks/u/approve",
        ] {
            assert!(is_lease_request(path), "{path}");
        }
        for path in [
            "/worker/workflow-tasks/poll",
            "/worker/activity-tasks/t/status",
            "/worker/activity-tasks//complete",
            "/workflows/t/complete",
        ] {
            assert!(!is_lease_request(path), "{path}");
        }
        let (post, delete) = (reqwest::Method::POST, reqwest::Method::DELETE);
        assert!(is_worker_request(&post, "/worker/heartbeat"));
        assert!(is_worker_request(&post, "/worker/sessions"));
        assert!(is_worker_request(&post, "/worker/sessions/s/heartbeat"));
        assert!(is_worker_request(&delete, "/worker/sessions/s"));
        assert!(!is_worker_request(&delete, "/worker/sessions/s/heartbeat"));
        assert!(!is_worker_request(&post, "/worker/sessions/s"));
        assert!(!is_worker_request(
            &reqwest::Method::GET,
            "/worker/heartbeat"
        ));
    }
}

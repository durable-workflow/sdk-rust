//! Discovery of Native cancellation scope execution
//! (`server_capabilities.cancellation_scopes` version 1, Server #1800).
//!
//! Scope authoring, scope requests and scoped child workflows are enabled only
//! when the Server advertises this block and the worker's cooperative
//! registration was confirmed.

use serde_json::Value;
use std::collections::BTreeSet;

/// The scope contract version this SDK implements.
pub(crate) const VERSION: u64 = 1;
/// The workflow-task command that requests a scope's cancellation.
pub(crate) const REQUEST_COMMAND: &str = "request_scope_cancellation";

/// What the Server's version 1 block allows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScopeCapability {
    member_kinds: BTreeSet<String>,
    activity_policies: BTreeSet<String>,
    child_policies: BTreeSet<String>,
}

fn names(value: &Value) -> Option<BTreeSet<String>> {
    value
        .as_array()?
        .iter()
        .map(|name| name.as_str().map(str::to_owned))
        .collect()
}

impl ScopeCapability {
    /// Read version 1 from `server_capabilities`. Anything else is `None`,
    /// so the SDK keeps refusing with `cancellation_scope_execution_not_supported`.
    pub(crate) fn advertised(capabilities: &Value) -> Option<Self> {
        let block = capabilities.get("cancellation_scopes")?;
        if block["supported"] != true
            || block["version"].as_u64() != Some(VERSION)
            || block["minimum_protocol_version"] != "1.20"
            || block["worker_capability"] != "cooperative_cancellation"
            || block["request_command"] != REQUEST_COMMAND
        {
            return None;
        }
        let routes = names(&block["routes"])?;
        if ["open", "checkpoint", "prepare", "deliver"]
            .iter()
            .any(|route| !routes.contains(*route))
        {
            return None;
        }
        // A Server that lists its commands must list the request command.
        if let Some(commands) = capabilities.get("supported_workflow_task_commands") {
            if !names(commands)?.contains(REQUEST_COMMAND) {
                return None;
            }
        }
        Some(Self {
            member_kinds: names(&block["member_kinds"])?,
            activity_policies: names(&block["activity_cancellation_policies"])?,
            child_policies: names(&block["child_cancellation_policies"])?,
        })
    }

    /// Native's version 1 block, for offline replay of a cooperative worker.
    pub(crate) fn native_v1() -> Self {
        let names = |values: &[&str]| values.iter().map(|value| (*value).to_owned()).collect();
        Self {
            member_kinds: names(&["activity", "timer", "child_workflow"]),
            activity_policies: names(&["try_cancel", "wait_cancellation_completed"]),
            child_policies: names(&["try_cancel", "wait_cancellation_completed", "abandon"]),
        }
    }

    pub(crate) fn admits_member(&self, kind: &str) -> bool {
        self.member_kinds.contains(kind)
    }

    pub(crate) fn admits_activity_policy(&self, policy: &str) -> bool {
        self.activity_policies.contains(policy)
    }

    pub(crate) fn admits_child_policy(&self, policy: &str) -> bool {
        self.child_policies.contains(policy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn native() -> Value {
        json!({
            "supported_workflow_task_commands": ["complete_workflow", "request_scope_cancellation"],
            "cancellation_scopes": {
                "supported": true, "version": 1, "minimum_protocol_version": "1.20",
                "worker_capability": "cooperative_cancellation",
                "request_command": "request_scope_cancellation",
                "routes": ["open", "checkpoint", "prepare", "deliver"],
                "member_kinds": ["activity", "timer", "child_workflow"],
                "refused_member_kinds": ["signal_wait", "condition_wait", "local_activity"],
                "activity_cancellation_policies": ["try_cancel", "wait_cancellation_completed"],
                "child_cancellation_policies": ["try_cancel", "wait_cancellation_completed", "abandon"],
                "child_request_context": "durable-workflow.cancellation-context/v1",
                "competing_roots": "conflict_recorded"
            }
        })
    }

    #[test]
    fn reads_the_native_version_1_block() {
        let capability = ScopeCapability::advertised(&native()).expect("version 1");
        assert_eq!(capability, ScopeCapability::native_v1());
        assert!(capability.admits_member("activity"));
        assert!(capability.admits_member("timer"));
        assert!(capability.admits_member("child_workflow"));
        assert!(!capability.admits_member("signal_wait"));
        assert!(!capability.admits_member("local_activity"));
        assert!(capability.admits_activity_policy("try_cancel"));
        assert!(!capability.admits_activity_policy("abandon"));
        assert!(capability.admits_child_policy("abandon"));
    }

    #[test]
    fn refuses_a_missing_unsupported_or_different_block() {
        assert_eq!(ScopeCapability::advertised(&json!({})), None);
        for (pointer, value) in [
            ("/cancellation_scopes/supported", json!(false)),
            ("/cancellation_scopes/version", json!(2)),
            (
                "/cancellation_scopes/minimum_protocol_version",
                json!("1.21"),
            ),
            ("/cancellation_scopes/worker_capability", json!("other")),
            ("/cancellation_scopes/request_command", json!("other")),
            (
                "/cancellation_scopes/routes",
                json!(["open", "prepare", "deliver"]),
            ),
            ("/cancellation_scopes/member_kinds", json!("activity")),
            (
                "/supported_workflow_task_commands",
                json!(["complete_workflow"]),
            ),
        ] {
            let mut capabilities = native();
            *capabilities.pointer_mut(pointer).unwrap() = value;
            assert_eq!(
                ScopeCapability::advertised(&capabilities),
                None,
                "{pointer}"
            );
        }
        // A Server that lists no command catalogue still advertises the block.
        let mut capabilities = native();
        capabilities
            .as_object_mut()
            .unwrap()
            .remove("supported_workflow_task_commands");
        assert!(ScopeCapability::advertised(&capabilities).is_some());
    }
}

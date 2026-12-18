//! Discovery of Native cancellation scope execution
//! (`server_capabilities.cancellation_scopes` version 1, Server #1800).
//!
//! Scope authoring, scope requests and scoped child workflows are enabled only
//! when the Server advertises this block and the worker's cooperative
//! registration was confirmed. Signal and condition waits join a scope only
//! when `member_kinds` lists them (Native 3.63.0, Server #1808), and a scope's
//! cancellation is delivered at a selection handle only when
//! `delivery_call_kinds` lists `selection_handle`. A scoped activity uses the
//! `abandon` cancellation policy only when `activity_cancellation_policies`
//! lists it (Native 3.67.0, Server #1808).

use serde_json::Value;
use std::collections::BTreeSet;

/// The scope contract version this SDK implements.
pub(crate) const VERSION: u64 = 1;
/// The workflow-task command that requests a scope's cancellation.
pub(crate) const REQUEST_COMMAND: &str = "request_scope_cancellation";

/// The boundary kinds a block without `delivery_call_kinds` delivers at:
/// every call kind except `selection_handle` (Server #1808).
const EARLIER_DELIVERY_CALL_KINDS: [&str; 7] = [
    "activity",
    "local_activity",
    "timer",
    "condition",
    "signal",
    "child",
    "parallel",
];

/// What the Server's version 1 block allows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScopeCapability {
    member_kinds: BTreeSet<String>,
    activity_policies: BTreeSet<String>,
    child_policies: BTreeSet<String>,
    delivery_call_kinds: BTreeSet<String>,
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
        let delivery_call_kinds = match block.get("delivery_call_kinds") {
            None | Some(Value::Null) => EARLIER_DELIVERY_CALL_KINDS
                .iter()
                .map(|kind| (*kind).to_owned())
                .collect(),
            Some(kinds) => names(kinds)?,
        };
        Some(Self {
            member_kinds: names(&block["member_kinds"])?,
            activity_policies: names(&block["activity_cancellation_policies"])?,
            child_policies: names(&block["child_cancellation_policies"])?,
            delivery_call_kinds,
        })
    }

    /// Native's current version 1 block (3.67.0 and later), for offline
    /// replay of a cooperative worker: signal and condition waits are
    /// members, delivery takes a selection handle, and a scoped activity may
    /// use `abandon`.
    pub(crate) fn native_v1() -> Self {
        let names = |values: &[&str]| values.iter().map(|value| (*value).to_owned()).collect();
        Self {
            member_kinds: names(&[
                "activity",
                "timer",
                "child_workflow",
                "local_activity",
                "signal_wait",
                "condition_wait",
            ]),
            activity_policies: names(&["try_cancel", "wait_cancellation_completed", "abandon"]),
            child_policies: names(&["try_cancel", "wait_cancellation_completed", "abandon"]),
            delivery_call_kinds: EARLIER_DELIVERY_CALL_KINDS
                .iter()
                .copied()
                .chain(["selection_handle"])
                .map(str::to_owned)
                .collect(),
        }
    }

    /// The same block without signal and condition wait members, as Native
    /// advertised it before 3.63.0.
    pub(crate) fn without_wait_members(mut self) -> Self {
        self.member_kinds.remove("signal_wait");
        self.member_kinds.remove("condition_wait");
        self
    }

    /// The same block without `abandon` for scoped activities, as Native
    /// advertised it before 3.67.0.
    pub(crate) fn without_scoped_abandon(mut self) -> Self {
        self.activity_policies.remove("abandon");
        self
    }

    pub(crate) fn admits_member(&self, kind: &str) -> bool {
        self.member_kinds.contains(kind)
    }

    /// Whether scope delivery takes a boundary of this call kind.
    pub(crate) fn delivers_at(&self, call_kind: &str) -> bool {
        self.delivery_call_kinds.contains(call_kind)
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

    /// Native 3.63.0's block (Server #1808).
    fn native_3_63() -> Value {
        let mut capabilities = native();
        let block = &mut capabilities["cancellation_scopes"];
        block["member_kinds"] = json!([
            "activity",
            "timer",
            "child_workflow",
            "local_activity",
            "signal_wait",
            "condition_wait"
        ]);
        block["refused_member_kinds"] = json!([]);
        block["delivery_call_kinds"] = json!([
            "activity",
            "local_activity",
            "timer",
            "condition",
            "signal",
            "child",
            "parallel",
            "selection_handle"
        ]);
        capabilities
    }

    impl ScopeCapability {
        fn without_member(mut self, kind: &str) -> Self {
            self.member_kinds.remove(kind);
            self
        }

        fn without_delivery(mut self, kind: &str) -> Self {
            self.delivery_call_kinds.remove(kind);
            self
        }
    }

    #[test]
    fn reads_the_native_version_1_block() {
        let capability = ScopeCapability::advertised(&native()).expect("version 1");
        assert_eq!(
            capability,
            ScopeCapability::native_v1()
                .without_wait_members()
                .without_scoped_abandon()
                .without_member("local_activity")
                .without_delivery("selection_handle")
        );
        assert!(capability.admits_member("activity"));
        assert!(capability.admits_member("timer"));
        assert!(capability.admits_member("child_workflow"));
        assert!(!capability.admits_member("signal_wait"));
        assert!(!capability.admits_member("condition_wait"));
        assert!(!capability.admits_member("local_activity"));
        assert!(capability.admits_activity_policy("try_cancel"));
        assert!(!capability.admits_activity_policy("abandon"));
        assert!(capability.admits_child_policy("abandon"));
        // A block without delivery_call_kinds delivers at every call kind
        // except a selection handle.
        for kind in EARLIER_DELIVERY_CALL_KINDS {
            assert!(capability.delivers_at(kind), "{kind}");
        }
        assert!(!capability.delivers_at("selection_handle"));
    }

    #[test]
    fn reads_signal_and_condition_wait_members_from_native_3_63() {
        let capability = ScopeCapability::advertised(&native_3_63()).expect("version 1");
        assert_eq!(
            capability,
            ScopeCapability::native_v1().without_scoped_abandon()
        );
        assert!(capability.admits_member("signal_wait"));
        assert!(capability.admits_member("condition_wait"));
        assert!(capability.delivers_at("signal"));
        assert!(capability.delivers_at("selection_handle"));
        // Each list is read on its own.
        let mut capabilities = native_3_63();
        capabilities["cancellation_scopes"]["delivery_call_kinds"] = json!(["activity", "timer"]);
        let capability = ScopeCapability::advertised(&capabilities).unwrap();
        assert!(capability.admits_member("signal_wait"));
        assert!(!capability.delivers_at("signal"));
        assert!(!capability.delivers_at("selection_handle"));
        let mut capabilities = native_3_63();
        capabilities["cancellation_scopes"]["delivery_call_kinds"] = json!("selection_handle");
        assert_eq!(ScopeCapability::advertised(&capabilities), None);
    }

    #[test]
    fn reads_scoped_abandon_activities_from_native_3_67() {
        // Server #1808: Native 3.67.0 lists abandon for scoped activities.
        let mut capabilities = native_3_63();
        capabilities["cancellation_scopes"]["activity_cancellation_policies"] =
            json!(["try_cancel", "wait_cancellation_completed", "abandon"]);
        let capability = ScopeCapability::advertised(&capabilities).expect("version 1");
        assert_eq!(capability, ScopeCapability::native_v1());
        assert!(capability.admits_activity_policy("abandon"));
        assert!(!capability
            .clone()
            .without_scoped_abandon()
            .admits_activity_policy("abandon"));
        assert!(capability
            .without_scoped_abandon()
            .admits_activity_policy("try_cancel"));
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

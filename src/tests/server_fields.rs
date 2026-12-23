//! What a Server puts into every answer to a worker. The mock Server adds it
//! to the answers of tests that name only the fields they are about.

use super::*;
use std::collections::{HashMap, HashSet};

/// The tasks handed out so far, by task ID.
#[derive(Default)]
pub(crate) struct Tasks {
    handed_out: Mutex<HashMap<String, Value>>,
    /// The Server asks these workers to admit each activity.
    registered: Mutex<HashSet<String>>,
}

pub(crate) const REGISTRATION_TOKEN: &str = "00000000000000000000000000000000";
const LEASE: Duration = Duration::from_secs(3600);

fn at(after: Duration) -> Value {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap() + after;
    json!(wire_time::format_micros(
        wire_time::Timestamp::new(now.as_secs() as i64, now.subsec_nanos() as i32).unwrap()
    ))
}

impl Tasks {
    /// `namespace` and `body` are the request's. Refusals stay as they are.
    pub(crate) fn complete<'a>(
        &self,
        path: &str,
        namespace: &str,
        body: &str,
        status: &'a str,
        reply: &str,
    ) -> (&'a str, String) {
        let unchanged = (status, reply.to_owned());
        let unanswered = status.starts_with("404") && reply == r#"{"message":"not found"}"#;
        if !status.starts_with('2') && !unanswered {
            return unchanged;
        }
        let Ok(Value::Object(answer)) = serde_json::from_str(reply) else {
            return unchanged;
        };
        let mut answer = Value::Object(answer);
        let request: Value = serde_json::from_str(body).unwrap_or_default();
        let path = &path[path.find("/api/").unwrap_or(0)..];
        let parts: Vec<&str> = path.split('?').next().unwrap().split('/').collect();
        match parts.as_slice() {
            ["", "api", "cluster", "info"] => set(&mut answer, "version", json!("0.0.0")),
            ["", "api", "worker", "register"] if answer["registered"] == true => {
                if answer.get("registration_token").is_none() {
                    answer["worker_id"] = request["worker_id"].clone();
                }
                set(&mut answer, "registration_token", json!(REGISTRATION_TOKEN));
                set(&mut answer, "runtime", json!("rust"));
                set(&mut answer, "task_queue", request["task_queue"].clone());
                set(&mut answer, "namespace", json!(namespace));
                if let Some(worker) = request["worker_id"].as_str() {
                    self.registered.lock().unwrap().insert(worker.to_owned());
                }
            }
            ["", "api", "worker", "activity-tasks", "poll"] => self.activity(&request, &mut answer),
            ["", "api", "worker", "query-tasks", "poll"] => self.query(&request, &mut answer),
            ["", "api", "worker", "activity-tasks", id, step] => {
                let Some(task) = self.handed_out.lock().unwrap().get(*id).cloned() else {
                    return unchanged;
                };
                let lease = task["lease"].as_f64().map(Duration::from_secs_f64);
                match *step {
                    "admit" if answer.get("outcome").is_none() => {
                        answer = json!({"outcome": "admitted", "deadlines": {}});
                    }
                    "renew-lease" if answer.get("lease_renewed").is_none() => {
                        let session = answer
                            .get("worker_session")
                            .or_else(|| task.get("worker_session"))
                            .cloned();
                        answer = json!({"lease_renewed": true, "can_continue": true,
                            "cancel_requested": false, "heartbeat_recorded": false,
                            "workflow_task_id": task["task_id"],
                            "workflow_instance_id": task["workflow_id"],
                            "workflow_run_id": task["run_id"], "server_time": at(Duration::ZERO)});
                        if let Some(session) = session {
                            answer["worker_session"] = session;
                        }
                    }
                    "heartbeat" if !unanswered => {
                        set(&mut answer, "last_heartbeat_at", at(Duration::ZERO));
                        set(&mut answer, "heartbeat_recorded", json!(true));
                        set(&mut answer, "can_continue", json!(true));
                        set(&mut answer, "cancel_requested", json!(false));
                    }
                    _ => return unchanged,
                }
                set(&mut answer, "lease_expires_at", at(lease.unwrap_or(LEASE)));
                for name in [
                    "task_id",
                    "attempt_number",
                    "activity_execution_id",
                    "activity_attempt_id",
                    "lease_owner",
                ] {
                    set(&mut answer, name, task[name].clone());
                }
            }
            ["", "api", "worker", "query-tasks", id, "status"]
                if answer.get("can_continue").is_none() =>
            {
                let Some(mut task) = self.handed_out.lock().unwrap().get(*id).cloned() else {
                    return unchanged;
                };
                task["can_continue"] = json!(true);
                task["query_task_status"] = json!("leased");
                task["reason"] = Value::Null;
                task["server_time"] = at(Duration::ZERO);
                answer = task;
            }
            _ => return unchanged,
        }
        (
            if unanswered { "200 OK" } else { status },
            answer.to_string(),
        )
    }

    fn activity(&self, request: &Value, answer: &mut Value) {
        if answer["task"].is_null() {
            return;
        }
        if answer.get("server_time").is_none() {
            answer["server_time"] = at(Duration::ZERO);
            let task = &mut answer["task"];
            identify(task, request);
            set(task, "activity_execution_id", json!("execution"));
            set(task, "attempt_number", json!(1));
            shorten(task);
        }
        let sent = answer["server_time"]
            .as_str()
            .and_then(wire_time::parse_instant);
        let task = &mut answer["task"];
        if request["worker_id"]
            .as_str()
            .is_some_and(|worker| self.registered.lock().unwrap().contains(worker))
        {
            set(task, "admission_required", json!(true));
        }
        set(task, "lease_expires_at", at(LEASE));
        let lease = task["lease_expires_at"]
            .as_str()
            .and_then(wire_time::parse_instant)
            .zip(sent)
            .and_then(|(end, start)| wire_time::until(end, start));
        let mut kept = task.clone();
        kept["lease"] = json!(lease.map(|lease| lease.as_secs_f64()));
        self.keep(&kept, "task_id");
    }

    fn query(&self, request: &Value, answer: &mut Value) {
        let task = &mut answer["task"];
        if task.is_null() {
            return;
        }
        identify(task, request);
        shorten(task);
        set(task, "query_task_attempt", json!(1));
        set(task, "server_time", at(Duration::ZERO));
        set(task, "query_admitted_at", at(Duration::ZERO));
        set(task, "lease_expires_at", at(LEASE));
        let lease = task["lease_expires_at"].clone();
        set(task, "query_deadline_at", lease);
        self.keep(task, "query_task_id");
    }

    fn keep(&self, task: &Value, id: &str) {
        if let Some(id) = task[id].as_str() {
            self.handed_out
                .lock()
                .unwrap()
                .insert(id.to_owned(), task.clone());
        }
    }
}

fn identify(task: &mut Value, request: &Value) {
    set(task, "workflow_id", json!("workflow"));
    set(task, "run_id", json!("run"));
    set(task, "lease_owner", request["worker_id"].clone());
    set(task, "task_queue", request["task_queue"].clone());
}

/// A lease can't be longer than a day.
fn shorten(task: &mut Value) {
    if task["lease_expires_at"].as_str() > at(Duration::from_secs(86_400)).as_str() {
        task["lease_expires_at"] = at(LEASE);
    }
}

fn set(object: &mut Value, name: &str, value: Value) {
    if object.get(name).is_none() {
        object[name] = value;
    }
}

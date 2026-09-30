use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PendingWork {
    pub tool_use_id: Option<String>,
    pub task_id: Option<String>,
}

fn finished(status: &Value) -> bool {
    matches!(
        status.as_str(),
        Some("completed" | "failed" | "stopped" | "killed")
    )
}

/// Inspect Claude stream-json task lifetimes without interpreting model text
/// or shell output. A tool result that launches a task is not its completion.
pub(crate) fn pending(backend: &str, log: &str) -> Vec<PendingWork> {
    if backend != "claude" {
        return Vec::new();
    }
    let mut calls = BTreeMap::<String, String>::new();
    let mut work = BTreeMap::<String, PendingWork>::new();
    let mut tasks = BTreeMap::<String, String>::new();
    let mut completed = BTreeSet::<String>::new();
    for line in log.lines() {
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if record["parent_tool_use_id"].is_string()
            || record["owned_by_subagent"] == true
            || record["ambient"] == true
        {
            continue;
        }
        if record["type"] == "system" {
            let Some(task) = record["task_id"].as_str() else {
                continue;
            };
            let call = record["tool_use_id"].as_str();
            let key = call
                .map(str::to_owned)
                .or_else(|| tasks.get(task).cloned())
                .unwrap_or_else(|| format!("task:{task}"));
            if (record["subtype"] == "task_notification" && finished(&record["status"]))
                || (record["subtype"] == "task_updated" && finished(&record["patch"]["status"]))
            {
                completed.insert(task.into());
                work.retain(|id, pending| id != &key && pending.task_id.as_deref() != Some(task));
                continue;
            }
            match record["subtype"].as_str() {
                Some("task_started") => {
                    tasks.insert(task.into(), key.clone());
                    if record["is_backgrounded"] != false && !completed.contains(task) {
                        work.insert(
                            key,
                            PendingWork {
                                tool_use_id: call.map(str::to_owned),
                                task_id: Some(task.into()),
                            },
                        );
                    }
                }
                Some("task_updated")
                    if record["patch"]["is_backgrounded"] == true && !completed.contains(task) =>
                {
                    tasks.insert(task.into(), key.clone());
                    let tool_use_id = call
                        .map(str::to_owned)
                        .or_else(|| (!key.starts_with("task:")).then(|| key.clone()));
                    work.entry(key).or_insert(PendingWork {
                        tool_use_id,
                        task_id: Some(task.into()),
                    });
                }
                _ => {}
            }
            continue;
        }
        let Some(blocks) = record.pointer("/message/content").and_then(Value::as_array) else {
            continue;
        };
        for block in blocks {
            if record["type"] == "assistant" && block["type"] == "tool_use" {
                let (Some(id), Some(name)) = (block["id"].as_str(), block["name"].as_str()) else {
                    continue;
                };
                if calls.insert(id.into(), name.into()).is_some() {
                    continue;
                }
                if matches!(name, "Bash" | "Agent" | "Task")
                    && block["input"]["run_in_background"] == true
                {
                    work.entry(id.into()).or_insert(PendingWork {
                        tool_use_id: Some(id.into()),
                        task_id: None,
                    });
                }
            } else if record["type"] == "user" && block["type"] == "tool_result" {
                let Some(id) = block["tool_use_id"].as_str() else {
                    continue;
                };
                let output = &record["tool_use_result"];
                let name = calls.get(id).map(String::as_str);
                let task = match name {
                    Some("Bash") => output["backgroundTaskId"].as_str(),
                    Some("Monitor") => output["taskId"].as_str(),
                    Some("Agent" | "Task") if output["status"] == "async_launched" => {
                        output["agentId"].as_str()
                    }
                    _ => None,
                };
                if let Some(task) = task {
                    if let Some(previous) = tasks.insert(task.into(), id.into()) {
                        if previous != id {
                            work.remove(&previous);
                        }
                    }
                    if !completed.contains(task) {
                        work.insert(
                            id.into(),
                            PendingWork {
                                tool_use_id: Some(id.into()),
                                task_id: Some(task.into()),
                            },
                        );
                    } else {
                        work.remove(id);
                    }
                } else if block["is_error"] == true
                    || (matches!(name, Some("Agent" | "Task")) && output["status"] == "completed")
                    || (name == Some("Bash")
                        && output["stdout"].is_string()
                        && output["stderr"].is_string()
                        && output["interrupted"].is_boolean())
                {
                    work.remove(id);
                }
            }
        }
    }
    work.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: &str = r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"bash-1","name":"Bash","input":{"command":"sleep 10","run_in_background":true}}]}}"#;
    const LAUNCH: &str = r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"bash-1","content":"redacted"}]},"tool_use_result":{"stdout":"","stderr":"","interrupted":false,"backgroundTaskId":"shell-1"}}"#;

    #[test]
    fn background_launch_result_is_still_pending() {
        assert_eq!(
            pending("claude", START)[0].tool_use_id.as_deref(),
            Some("bash-1")
        );
        assert_eq!(
            pending("claude", &format!("{START}\n{LAUNCH}")),
            vec![PendingWork {
                tool_use_id: Some("bash-1".into()),
                task_id: Some("shell-1".into())
            }]
        );
    }

    #[test]
    fn completed_shell_is_not_pending() {
        let result = r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"bash-1","content":"done"}]},"tool_use_result":{"stdout":"done","stderr":"","interrupted":false}}"#;
        assert!(pending("claude", &format!("{START}\n{result}")).is_empty());
        for status in ["completed", "failed", "stopped"] {
            let notification = serde_json::json!({"type":"system","subtype":"task_notification","task_id":"shell-1","status":status});
            assert!(pending("claude", &format!("{START}\n{LAUNCH}\n{notification}")).is_empty());
        }
    }

    #[test]
    fn reading_partial_output_is_not_completion() {
        let read = r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"read-1","name":"Read","input":{"file_path":"/tasks/shell-1.output"}}]}}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"read-1","content":"partial output"}]}}"#;
        let log = format!("{START}\n{LAUNCH}\n{read}");
        assert_eq!(pending("claude", &log).len(), 1);
        let completed = r#"{"type":"system","subtype":"task_updated","task_id":"shell-1","patch":{"status":"completed"}}"#;
        assert!(pending("claude", &format!("{log}\n{completed}")).is_empty());
    }

    #[test]
    fn tasks_and_monitors_need_completion_not_start_results() {
        let log = r#"{"type":"system","subtype":"task_started","task_id":"agent-1","tool_use_id":"call-1","is_backgrounded":true,"task_type":"local_agent"}
{"type":"assistant","message":{"content":[{"type":"tool_use","id":"monitor-1","name":"Monitor","input":{"command":"watch"}}]}}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"monitor-1","content":"redacted"}]},"tool_use_result":{"taskId":"watch-1","timeoutMs":1000}}"#;
        assert_eq!(pending("claude", log).len(), 2);
        let done = r#"{"type":"system","subtype":"task_notification","task_id":"agent-1","status":"completed"}
{"type":"system","subtype":"task_notification","task_id":"watch-1","status":"stopped"}"#;
        assert!(pending("claude", &format!("{log}\n{done}")).is_empty());
    }

    #[test]
    fn ordinary_runs_prose_and_other_backends_are_not_signals() {
        let log = r#"{"type":"assistant","message":{"content":[{"type":"text","text":"I'll wait for background work"},{"type":"tool_use","id":"normal","name":"Bash","input":{"command":"true"}}]}}
{"type":"system","subtype":"task_started","task_id":"foreground","is_backgrounded":false}
{"type":"system","subtype":"task_started","task_id":"ambient","ambient":true}"#;
        assert!(pending("claude", log).is_empty());
        assert!(pending("codex", START).is_empty());
        assert!(pending("pi", START).is_empty());
    }

    #[test]
    fn foreground_task_transition_preserves_the_tool_use_id() {
        let start = r#"{"type":"system","subtype":"task_started","task_id":"shell-1","tool_use_id":"bash-1","is_backgrounded":false}
{"type":"system","subtype":"task_updated","task_id":"shell-1","patch":{"is_backgrounded":true}}"#;
        assert_eq!(
            pending("claude", start)[0].tool_use_id.as_deref(),
            Some("bash-1")
        );
        let done = r#"{"type":"system","subtype":"task_updated","task_id":"shell-1","patch":{"status":"killed"}}"#;
        assert!(pending("claude", &format!("{start}\n{done}")).is_empty());
    }

    #[test]
    fn agent_results_and_task_ids_without_call_ids_are_paired() {
        let start = r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"agent-call","name":"Agent","input":{"run_in_background":true}}]}}
{"type":"system","subtype":"task_started","task_id":"agent-task","is_backgrounded":true}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"agent-call","content":"redacted"}]},"tool_use_result":{"status":"async_launched","agentId":"agent-task"}}"#;
        assert_eq!(
            pending("claude", start),
            vec![PendingWork {
                tool_use_id: Some("agent-call".into()),
                task_id: Some("agent-task".into())
            }]
        );
        let done = r#"{"type":"system","subtype":"task_notification","task_id":"agent-task","status":"completed"}"#;
        assert!(pending("claude", &format!("{start}\n{done}")).is_empty());
        let result = r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"agent-call","content":"redacted"}]},"tool_use_result":{"status":"completed"}}"#;
        assert!(pending(
            "claude",
            &format!("{}\n{result}", start.lines().next().unwrap())
        )
        .is_empty());
    }

    #[test]
    fn failed_launches_and_late_launch_results_do_not_reopen_tasks() {
        let denied = r#"{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"bash-1","is_error":true,"content":"denied"}]}}"#;
        assert!(pending("claude", &format!("{START}\n{denied}")).is_empty());
        let done = r#"{"type":"system","subtype":"task_notification","task_id":"shell-1","tool_use_id":"bash-1","status":"completed"}"#;
        assert!(pending("claude", &format!("{START}\n{done}\n{LAUNCH}\n{START}")).is_empty());
    }

    #[test]
    fn completion_matches_the_task_when_its_tool_use_id_changes() {
        let done = r#"{"type":"system","subtype":"task_notification","task_id":"shell-1","tool_use_id":"resumed-call","status":"completed"}"#;
        assert!(pending("claude", &format!("{START}\n{LAUNCH}\n{done}")).is_empty());
    }
}

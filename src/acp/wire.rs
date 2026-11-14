//! JSON-RPC 2.0 framing and the ACP v1 shapes the front sends.
//!
//! Messages are single lines of JSON. Requests carry an `id`, which may be
//! `null`, and a `method`; notifications a `method` and no `id` key; a line
//! with an `id` and no `method` is a response to a request this side sent,
//! and the front sends none. Every line the front writes passes
//! [`super::subprocess::redact`].

use serde_json::{json, Value};
use std::io::Write;
use std::sync::{Arc, Mutex};

pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;
/// ACP's code for a session or other resource the agent does not know.
pub const RESOURCE_NOT_FOUND: i64 = -32002;

/// One message read from the client.
#[derive(Debug, Clone, PartialEq)]
pub enum Incoming {
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    /// A response to a request this side sent.
    Response,
}

/// A JSON-RPC error answered to a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(INVALID_PARAMS, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(RESOURCE_NOT_FOUND, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(INTERNAL_ERROR, message)
    }
}

/// Read one line as a message, or the error response a malformed line earns.
pub fn parse(line: &str) -> Result<Incoming, Value> {
    let value: Value = serde_json::from_str(line)
        .map_err(|error| error_response(&Value::Null, PARSE_ERROR, &format!("{error}")))?;
    let Some(object) = value.as_object() else {
        return Err(error_response(
            &Value::Null,
            INVALID_REQUEST,
            "a message must be a JSON object",
        ));
    };
    let id = object.get("id").cloned();
    let params = object.get("params").cloned().unwrap_or(Value::Null);
    match (object.get("method"), id) {
        (Some(Value::String(method)), Some(id)) => Ok(Incoming::Request {
            id,
            method: method.clone(),
            params,
        }),
        (Some(Value::String(method)), None) => Ok(Incoming::Notification {
            method: method.clone(),
            params,
        }),
        (None, Some(_)) if object.contains_key("result") || object.contains_key("error") => {
            Ok(Incoming::Response)
        }
        (_, id) => Err(error_response(
            &id.unwrap_or(Value::Null),
            INVALID_REQUEST,
            "a message needs a string method, or an id with a result or error",
        )),
    }
}

pub fn result_response(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

pub fn error_response(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

pub fn notification(method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

/// The client's stdout: every write is one whole message line.
#[derive(Clone)]
pub struct Output {
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
}

impl Output {
    pub fn new(writer: Box<dyn Write + Send>) -> Self {
        Self {
            writer: Arc::new(Mutex::new(writer)),
        }
    }

    /// Write `message` as one line. A client that has gone away cannot be
    /// told anything, so a failed write is reported on stderr only.
    pub fn send(&self, message: &Value) {
        let mut line = super::subprocess::redact(&message.to_string());
        line.push('\n');
        let mut writer = self
            .writer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(error) = writer
            .write_all(line.as_bytes())
            .and_then(|()| writer.flush())
        {
            super::subprocess::diagnostic(&format!("write to client failed: {error}"));
        }
    }
}

/// Why a prompt turn ended, as ACP names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    Cancelled,
    /// The agent will not carry the work further as it was asked: the run's
    /// work stopped short, and its last message says how to continue it.
    Refusal,
}

impl StopReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EndTurn => "end_turn",
            Self::Cancelled => "cancelled",
            Self::Refusal => "refusal",
        }
    }
}

/// The state ACP gives a tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
}

impl ToolStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InProgress => "in_progress",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// One `session/update` body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Update {
    AgentMessage(String),
    AgentThought(String),
    /// A user turn, as a replayed history shows it.
    UserMessage(String),
    ToolCall {
        id: String,
        title: String,
        /// ACP's tool kind: `read`, `edit`, `execute`, `search`, `other` and
        /// the rest of its set.
        kind: String,
        status: ToolStatus,
        /// The structured input the tool was called with.
        raw_input: Option<Value>,
        /// Text shown with the call before it has a result.
        text: Option<String>,
    },
    ToolCallUpdate {
        id: String,
        status: ToolStatus,
        text: Option<String>,
    },
    /// The session's title.
    SessionInfo {
        title: String,
    },
}

impl Update {
    pub fn to_json(&self) -> Value {
        fn chunk(kind: &str, text: &str) -> Value {
            json!({"sessionUpdate": kind, "content": {"type": "text", "text": text}})
        }
        match self {
            Self::AgentMessage(text) => chunk("agent_message_chunk", text),
            Self::AgentThought(text) => chunk("agent_thought_chunk", text),
            Self::UserMessage(text) => chunk("user_message_chunk", text),
            Self::ToolCall {
                id,
                title,
                kind,
                status,
                raw_input,
                text,
            } => {
                let mut update = json!({
                    "sessionUpdate": "tool_call", "toolCallId": id, "title": title,
                    "kind": kind, "status": status.as_str()
                });
                if let Some(raw_input) = raw_input {
                    update["rawInput"] = raw_input.clone();
                }
                if let Some(text) = text {
                    update["content"] = tool_content(text);
                }
                update
            }
            Self::SessionInfo { title } => {
                json!({"sessionUpdate": "session_info_update", "title": title})
            }
            Self::ToolCallUpdate { id, status, text } => {
                let mut update = json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": id,
                    "status": status.as_str()
                });
                if let Some(text) = text {
                    update["content"] = tool_content(text);
                }
                update
            }
        }
    }

    /// The `session/update` notification carrying this update for `session`.
    pub fn notification(&self, session: &str) -> Value {
        notification(
            "session/update",
            json!({"sessionId": session, "update": self.to_json()}),
        )
    }
}

/// A tool call's `content`: one text block.
fn tool_content(text: &str) -> Value {
    json!([{"type": "content", "content": {"type": "text", "text": text}}])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_a_notification_and_a_response_are_told_apart() {
        assert_eq!(
            parse(
                r#"{"jsonrpc":"2.0","id":7,"method":"initialize","params":{"protocolVersion":2}}"#
            ),
            Ok(Incoming::Request {
                id: json!(7),
                method: "initialize".into(),
                params: json!({"protocolVersion": 2}),
            })
        );
        assert_eq!(
            parse(r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s"}}"#),
            Ok(Incoming::Notification {
                method: "session/cancel".into(),
                params: json!({"sessionId": "s"}),
            })
        );
        assert_eq!(
            parse(r#"{"jsonrpc":"2.0","id":"x","result":{}}"#),
            Ok(Incoming::Response)
        );
        assert_eq!(
            parse(r#"{"jsonrpc":"2.0","id":null,"method":"initialize"}"#),
            Ok(Incoming::Request {
                id: Value::Null,
                method: "initialize".into(),
                params: Value::Null,
            })
        );
    }

    #[test]
    fn malformed_lines_earn_error_responses() {
        let parse_error = parse("{not json").unwrap_err();
        assert_eq!(parse_error["error"]["code"], PARSE_ERROR);
        assert_eq!(parse_error["id"], Value::Null);
        let invalid = parse(r#"{"id":3,"method":4}"#).unwrap_err();
        assert_eq!(invalid["error"]["code"], INVALID_REQUEST);
        assert_eq!(invalid["id"], 3);
        assert_eq!(parse("[1]").unwrap_err()["error"]["code"], INVALID_REQUEST);
    }

    #[test]
    fn updates_take_acp_v1_shapes() {
        assert_eq!(
            Update::AgentMessage("hi".into()).notification("s1"),
            json!({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "s1",
                "update": {"sessionUpdate": "agent_message_chunk",
                           "content": {"type": "text", "text": "hi"}}}})
        );
        assert_eq!(
            Update::ToolCallUpdate {
                id: "t".into(),
                status: ToolStatus::Completed,
                text: Some("done".into()),
            }
            .to_json(),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "t", "status": "completed",
                   "content": [{"type": "content", "content": {"type": "text", "text": "done"}}]})
        );
    }
}

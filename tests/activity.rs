#[path = "common/slice_guard.rs"]
mod slice_guard;
use agent_delegate::activity::normalize;
use serde_json::Value;

#[test]
fn recorded_backend_shapes_keep_arguments_and_results_out_of_activity() {
    for (backend, fixture, expected) in [
        (
            "claude",
            include_str!("fixtures/activity/claude.jsonl"),
            vec![
                "turn-start",
                "tool-call",
                "usage",
                "tool-result",
                "turn-end",
            ],
        ),
        (
            "codex",
            include_str!("fixtures/activity/codex.jsonl"),
            vec![
                "turn-start",
                "tool-call",
                "tool-result",
                "usage",
                "turn-end",
            ],
        ),
        (
            "pi",
            include_str!("fixtures/activity/pi.jsonl"),
            vec![
                "turn-start",
                "tool-call",
                "usage",
                "tool-result",
                "message",
                "turn-end",
            ],
        ),
    ] {
        let activities: Vec<_> = fixture
            .lines()
            .flat_map(|line| normalize(backend, line))
            .collect();
        let kinds: Vec<_> = activities
            .iter()
            .map(|activity| activity.data["type"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, expected, "{backend}");
        assert!(
            activities
                .iter()
                .filter(|activity| activity.data["type"] != "message")
                .all(|activity| !activity.data.to_string().contains("[redacted]")),
            "{backend}"
        );
        assert_eq!(
            activities
                .iter()
                .find(|activity| activity.data["type"] == "tool-call")
                .unwrap()
                .data["call_id"],
            "call-1"
        );
        assert_eq!(
            activities
                .iter()
                .find(|activity| activity.data["type"] == "usage")
                .unwrap()
                .data["tokens"],
            serde_json::json!({"input":12,"cached_input":2,"output":3})
        );
    }
}

#[test]
fn tool_summary_is_bounded() {
    let record = serde_json::json!({"type":"response_item","payload":{"type":"custom_tool_call","name":"x".repeat(10_000),"call_id":"call-1"}}).to_string();
    let event = normalize("codex", &record).pop().unwrap();
    assert!(event.data["summary"].as_str().unwrap().chars().count() <= 200);
    assert!(event.data["tool"].as_str().unwrap().chars().count() <= 200);
    assert_eq!(event.data["input"], Value::Null);
}

#[test]
fn assistant_previews_are_bounded_and_terminal_safe() {
    let text = format!("Checking\n\x1b[31mthe gate {}", "x".repeat(10_000));
    for (backend, record) in [
        (
            "claude",
            serde_json::json!({"type":"assistant","message":{"content":[{"type":"text","text":text}]}}),
        ),
        (
            "codex",
            serde_json::json!({"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}}),
        ),
        (
            "pi",
            serde_json::json!({"type":"message","message":{"role":"assistant","content":[{"type":"text","text":text}]}}),
        ),
    ] {
        let event = normalize(backend, &record.to_string()).remove(0);
        let summary = event.data["summary"].as_str().unwrap();
        assert!(summary.starts_with("Checking "), "{backend}: {summary}");
        assert!(summary.chars().count() <= 200);
        assert!(!summary.contains('\n') && !summary.contains('\x1b'));
        assert_eq!(event.data["text"], Value::Null);
    }
    let user = serde_json::json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":text}]}});
    assert!(normalize("codex", &user.to_string()).is_empty());
}

use agent_delegate::activity::normalize;
use serde_json::Value;

#[test]
fn recorded_backend_shapes_normalize_without_content() {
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

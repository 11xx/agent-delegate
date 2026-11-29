//! The CoS worker broker and Local control API are external: verify the bridge
//! boundary, preflight diagnostics, dynamic model policy, and single-shot `ask`
//! lifecycle against isolated local fixtures without sending real ChatGPT
//! messages or borrowing the operator's browser session.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    data: PathBuf,
    calls: PathBuf,
}

impl Fixture {
    fn new(with_bridge: bool) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/cos-bridge-fixtures-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let data = root.join("data");
        let calls = root.join("calls");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(data.join("state")).unwrap();
        if with_bridge {
            executable::write_executable(
                &bin.join("cos-bridge"),
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$COS_CALLS\"\nif [ -n \"${COS_STDOUT:-}\" ]; then\n  printf '%s\\n' \"$COS_STDOUT\"\nelse\n  printf '{\"accepted\":true}\\n'\nfi\nexit \"${COS_EXIT:-0}\"\n",
            );
        }
        Self {
            root,
            bin,
            data,
            calls,
        }
    }

    fn catalog(&self, age_ms: u64) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let catalog = json!({
            "observedAt": now_ms - age_ms,
            "models": [
                {"id":"next-pro","label":"Next Pro","efforts":["pro"]},
                {"id":"next","label":"Next","efforts":["none","medium","xhigh"]},
                {"id":"previous","label":"Previous","efforts":["xhigh","pro"]}
            ]
        });
        fs::write(
            self.data.join("state/chat-models.json"),
            catalog.to_string(),
        )
        .unwrap();
    }

    fn settings(&self, model: &str, reasoning: &str) {
        fs::write(
            self.data.join("config.json"),
            json!({"multiAgent": {"defaultModel": model, "defaultReasoning": reasoning}})
                .to_string(),
        )
        .unwrap();
    }

    fn full_settings(
        &self,
        control_enabled: bool,
        allow_actions: bool,
        workers_enabled: bool,
        model: &str,
        reasoning: &str,
    ) {
        fs::write(
            self.data.join("config.json"),
            json!({
                "controlApi": {
                    "enabled": control_enabled,
                    "allowActions": allow_actions
                },
                "multiAgent": {
                    "enabled": workers_enabled,
                    "defaultModel": model,
                    "defaultReasoning": reasoning
                }
            })
            .to_string(),
        )
        .unwrap();
    }

    fn write_control_credentials(&self, port: u16, token: &str) {
        let dir = self.data.join("control-api");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("endpoint.json"),
            json!({"protocol": 1, "port": port}).to_string(),
        )
        .unwrap();
        fs::write(dir.join("token"), format!("{token}\n")).unwrap();
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(args)
            .env("PATH", &self.bin)
            .env("COS_CALLS", &self.calls)
            .output()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Captured HTTP request received by [`MockCosServer`].
#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: String,
}

type MockHandler = Arc<dyn Fn(&RecordedRequest, &mut TcpStream) + Send + Sync + 'static>;

/// Minimal loopback mock for CoS's Local control API (`127.0.0.1:<ephemeral>`).
struct MockCosServer {
    port: u16,
    stop: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl MockCosServer {
    fn start(token: &str, handler: MockHandler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_bg = Arc::clone(&requests);
        let expected_auth = format!("Bearer {token}");

        let thread = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_request(&mut stream) {
                            let auth_ok = req
                                .headers
                                .get("authorization")
                                .is_some_and(|v| v == &expected_auth);
                            let has_origin = req.headers.contains_key("origin");
                            requests_bg.lock().unwrap().push(req.clone());
                            if has_origin {
                                write_json_response(
                                    &mut stream,
                                    403,
                                    &json!({"error": "origin_forbidden"}),
                                );
                            } else if !auth_ok {
                                write_json_response(
                                    &mut stream,
                                    401,
                                    &json!({"error": "unauthorized"}),
                                );
                            } else {
                                handler(&req, &mut stream);
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            port,
            stop,
            requests,
            thread: Some(thread),
        }
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockCosServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).ok()? == 0 {
        return None;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let path = parts.next()?.to_owned();

    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let len = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body_bytes = vec![0u8; len];
    if len > 0 {
        reader.read_exact(&mut body_bytes).ok()?;
    }
    Some(RecordedRequest {
        method,
        path,
        headers,
        body: String::from_utf8_lossy(&body_bytes).into_owned(),
    })
}

fn write_json_response(stream: &mut TcpStream, status: u16, body: &Value) {
    let payload = body.to_string();
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

fn write_chunked_sse_frames(stream: &mut TcpStream, frames: &[String]) {
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
    let _ = stream.write_all(head.as_bytes());
    for frame in frames {
        let chunk = format!("{:x}\r\n{frame}\r\n", frame.len());
        let _ = stream.write_all(chunk.as_bytes());
        let _ = stream.flush();
    }
    let _ = stream.write_all(b"0\r\n\r\n");
    let _ = stream.flush();
}

fn fresh_models_payload() -> Value {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    json!({
        "state": "ready",
        "observedAt": now_ms,
        "models": [
            {"id":"next-pro","label":"Next Pro","efforts":["pro"]},
            {"id":"next","label":"Next","efforts":["none","medium","xhigh"]},
            {"id":"previous","label":"Previous","efforts":["xhigh","pro"]}
        ]
    })
}

fn health_payload(actions_enabled: bool, with_stream: bool, with_workers: bool) -> Value {
    let mut routes = vec![
        "/v1/health",
        "/v1/status",
        "/v1/sessions",
        "/v1/sessions/{id}",
        "/v1/sessions/{id}/events",
        "/v1/inputs",
        "/v1/models",
    ];
    if with_stream {
        routes.push("/v1/sessions/{id}/events/stream");
    }
    if with_workers {
        routes.push("/v1/workers/{ownerId}");
        routes.push("/v1/workers/{ownerId}/reports");
    }
    let mut action_routes = vec!["POST /v1/inputs"];
    if with_workers {
        action_routes.push("POST /v1/workers/{ownerId}/spawn");
        action_routes.push("POST /v1/workers/{ownerId}/message");
        action_routes.push("POST /v1/workers/{ownerId}/ack");
    }
    json!({
        "ok": true,
        "protocol": 1,
        "appVersion": "2.1.56",
        "routes": routes,
        "actions": {
            "enabled": actions_enabled,
            "routes": action_routes
        }
    })
}

// ---------------------------------------------------------------------------
// Existing cos-bridge boundary regression tests
// ---------------------------------------------------------------------------

#[test]
fn missing_cli_is_a_clear_refusal_without_installing_anything() {
    let fixture = Fixture::new(false);
    let output = fixture.run(&["cos", "health"]);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("cos-bridge is not installed"), "{error}");
    assert!(error.contains("never installs"), "{error}");
}

#[test]
fn read_commands_pass_through_to_the_installed_cli() {
    let fixture = Fixture::new(true);
    let output = fixture.run(&["cos", "health"]);
    assert!(output.status.success(), "{:?}", output);
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "{\"accepted\":true}\n"
    );
    assert_eq!(fs::read_to_string(&fixture.calls).unwrap(), "health\n");
}

#[test]
fn a_worker_spawn_refuses_automatic_or_stale_defaults_without_a_message() {
    let fixture = Fixture::new(true);
    fixture.catalog(0);
    fixture.settings("", "");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("Next (next) at xhigh"), "{error}");
    assert!(error.contains("No worker was created"), "{error}");
    assert!(!fixture.calls.exists());

    fixture.settings("previous", "xhigh");
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    assert!(!fixture.calls.exists());
}

#[test]
fn a_matched_dynamic_model_and_effort_pass_to_cos_bridge_unchanged() {
    let fixture = Fixture::new(true);
    fixture.catalog(0);
    fixture.settings("next", "xhigh");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{:?}", output);
    assert_eq!(
        fs::read_to_string(&fixture.calls).unwrap(),
        format!(
            "delegate\n--request-file\n{}\n--data-dir\n{}\n",
            request.display(),
            fixture.data.display()
        )
    );
}

#[test]
fn old_model_catalog_requires_refresh_instead_of_guessing() {
    let fixture = Fixture::new(true);
    fixture.catalog(4 * 24 * 60 * 60 * 1000);
    fixture.settings("next", "xhigh");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let output = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        request.to_str().unwrap(),
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains("older than 72 hours"));
    assert!(!fixture.calls.exists());
}

#[test]
fn exit_code_from_bridge_is_preserved() {
    let fixture = Fixture::new(true);
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["cos", "health"])
        .env("PATH", &fixture.bin)
        .env("COS_CALLS", &fixture.calls)
        .env("COS_EXIT", "17")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(17));
}

// ---------------------------------------------------------------------------
// Gap 1: Unified single-pass preflight & health/status enrichment
// ---------------------------------------------------------------------------

#[test]
fn preflight_surfaces_all_blockers_in_one_pass_when_api_off_and_catalog_stale() {
    let fixture = Fixture::new(false);
    fixture.catalog(35 * 24 * 60 * 60 * 1000);
    fixture.full_settings(false, false, false, "", "");

    let output = fixture.run(&[
        "cos",
        "preflight",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["schema"], "agent-delegate-cos-preflight/1");
    assert_eq!(report["ok"], false);
    assert_eq!(report["ready"]["read"], false);
    assert_eq!(report["ready"]["ask"], false);
    assert_eq!(report["ready"]["delegate"], false);
    assert_eq!(report["bridge"]["installed"], false);
    assert_eq!(report["control_api"]["config_enabled"], false);
    assert_eq!(report["control_api"]["config_allow_actions"], false);
    assert_eq!(report["workers"]["config_enabled"], false);
    assert_eq!(report["models"]["fresh"], false);
    assert!(report["models"]["age_hours"].as_f64().unwrap() > 72.0);
    assert_eq!(report["worker_policy"]["ok"], false);

    let failed_ids: Vec<&str> = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["ok"] == false)
        .map(|c| c["id"].as_str().unwrap())
        .collect();
    for expected in [
        "bridge_cli",
        "control_api_enabled",
        "control_api_runtime",
        "control_api_allow_actions",
        "workers_enabled",
        "model_catalog",
        "worker_model_policy",
    ] {
        assert!(
            failed_ids.contains(&expected),
            "missing failed check {expected}: {failed_ids:?}"
        );
    }

    let checklist = report["checklist"].as_array().unwrap();
    let joined = checklist
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(joined.contains("Local control API"), "{joined}");
    assert!(joined.contains("Allow actions"), "{joined}");
    assert!(joined.contains("Sub-agents"), "{joined}");
    assert!(joined.contains("Available ChatGPT models"), "{joined}");
    assert!(joined.contains("Default sub-agent model"), "{joined}");
}

#[test]
fn health_error_automatically_attaches_local_preflight_and_preserves_exit_code() {
    let fixture = Fixture::new(true);
    fixture.catalog(10 * 24 * 60 * 60 * 1000);
    fixture.full_settings(false, false, true, "", "");

    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args([
            "cos",
            "health",
            "--data-dir",
            fixture.data.to_str().unwrap(),
        ])
        .env("PATH", &fixture.bin)
        .env("COS_CALLS", &fixture.calls)
        .env(
            "COS_STDOUT",
            r#"{"error":"control_api_disabled: enable Local control API in CoS Settings > General > For developers"}"#,
        )
        .env("COS_EXIT", "1")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(payload["error"]
        .as_str()
        .unwrap()
        .contains("control_api_disabled"));
    assert_eq!(
        payload["local_preflight"]["schema"],
        "agent-delegate-cos-preflight/1"
    );
    assert_eq!(payload["local_preflight"]["models"]["fresh"], false);
    assert_eq!(payload["local_preflight"]["worker_policy"]["ok"], false);
    assert!(!payload["local_preflight"]["checklist"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn preflight_ask_scope_is_ready_without_workers_or_cos_bridge() {
    let fixture = Fixture::new(false);
    fixture.full_settings(true, true, false, "", "");
    let server = MockCosServer::start(
        "tok_preflight",
        Arc::new(|req, stream| match req.path.as_str() {
            "/v1/health" => write_json_response(stream, 200, &health_payload(true, true, false)),
            "/v1/models" => write_json_response(stream, 200, &fresh_models_payload()),
            _ => write_json_response(stream, 404, &json!({"error": "not_found"})),
        }),
    );
    fixture.write_control_credentials(server.port, "tok_preflight");

    let ask_out = fixture.run(&[
        "cos",
        "preflight",
        "--scope",
        "ask",
        "--tier",
        "pro",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert_eq!(
        ask_out.status.code(),
        Some(0),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&ask_out.stdout),
        String::from_utf8_lossy(&ask_out.stderr)
    );
    let report: Value = serde_json::from_slice(&ask_out.stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(report["ready"]["ask"], true);
    assert_eq!(report["ready"]["delegate"], false);
    assert_eq!(report["ask_policy"]["target"]["id"], "next-pro");
    assert_eq!(report["ask_policy"]["target"]["effort"], "pro");
    assert!(report["checklist"].as_array().unwrap().is_empty());

    // `cos health --preflight --scope ask` also works cleanly even without `cos-bridge`.
    let health_pf = fixture.run(&[
        "cos",
        "health",
        "--preflight",
        "--scope",
        "ask",
        "--tier",
        "pro",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert_eq!(health_pf.status.code(), Some(0));
    let payload: Value = serde_json::from_slice(&health_pf.stdout).unwrap();
    assert_eq!(payload["local_preflight"]["ready"]["ask"], true);
}

// ---------------------------------------------------------------------------
// Gap 2: Explicit Pro-tier opt-in and model selection on `cos delegate`
// ---------------------------------------------------------------------------

#[test]
fn delegate_refuses_pro_without_opt_in_and_accepts_explicit_pro_or_model() {
    let fixture = Fixture::new(true);
    fixture.catalog(0);
    fixture.settings("next-pro", "pro");
    let request = fixture.data.join("job.json");
    fs::write(&request, "{}").unwrap();
    let req_str = request.to_str().unwrap();
    let dir_str = fixture.data.to_str().unwrap();

    // Bare delegate refuses Pro defaults and hints at --allow-pro / --tier pro.
    let refused = fixture.run(&[
        "cos",
        "delegate",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8(refused.stderr).unwrap();
    assert!(stderr.contains("--allow-pro"), "{stderr}");
    assert!(stderr.contains("No worker was created"), "{stderr}");
    assert!(!fixture.calls.exists());

    // --tier pro accepts configured Pro defaults.
    let pro_ok = fixture.run(&[
        "cos",
        "delegate",
        "--tier",
        "pro",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(pro_ok.status.success(), "{:?}", pro_ok);
    assert!(fixture.calls.exists());
    fs::remove_file(&fixture.calls).unwrap();

    // --allow-pro accepts Pro defaults (including empty reasoning on single-effort Pro).
    fixture.settings("next-pro", "");
    let allow_ok = fixture.run(&[
        "cos",
        "delegate",
        "--allow-pro",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(allow_ok.status.success(), "{:?}", allow_ok);
    fs::remove_file(&fixture.calls).unwrap();

    // --allow-pro also accepts standard defaults, while --tier pro refuses standard defaults.
    fixture.settings("next", "xhigh");
    let allow_std = fixture.run(&[
        "cos",
        "delegate",
        "--allow-pro",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(allow_std.status.success(), "{:?}", allow_std);
    fs::remove_file(&fixture.calls).unwrap();

    let tier_pro_on_std = fixture.run(&[
        "cos",
        "delegate",
        "--tier",
        "pro",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(!tier_pro_on_std.status.success());
    assert!(!fixture.calls.exists());

    // Explicit --model matches non-default observed model, and still gates Pro effort.
    fixture.settings("previous", "xhigh");
    let explicit_ok = fixture.run(&[
        "cos",
        "delegate",
        "--model",
        "previous",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(explicit_ok.status.success(), "{:?}", explicit_ok);
    fs::remove_file(&fixture.calls).unwrap();

    fixture.settings("previous", "pro");
    let pro_effort_denied = fixture.run(&[
        "cos",
        "delegate",
        "--model",
        "previous",
        "--effort",
        "pro",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(!pro_effort_denied.status.success());
    assert!(!fixture.calls.exists());

    let pro_effort_ok = fixture.run(&[
        "cos",
        "delegate",
        "--model",
        "previous",
        "--effort",
        "pro",
        "--allow-pro",
        "--request-file",
        req_str,
        "--data-dir",
        dir_str,
    ]);
    assert!(pro_effort_ok.status.success(), "{:?}", pro_effort_ok);
}

// ---------------------------------------------------------------------------
// Gap 3: `cos models` and single-shot `cos ask` / `query`
// ---------------------------------------------------------------------------

#[test]
fn models_reads_live_api_and_falls_back_to_local_catalog() {
    let fixture = Fixture::new(false);
    fixture.catalog(0);

    // Without live API credentials, reads local catalog.
    let local_out = fixture.run(&[
        "cos",
        "models",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(local_out.status.success(), "{:?}", local_out);
    let local_json: Value = serde_json::from_slice(&local_out.stdout).unwrap();
    assert_eq!(local_json["source"], "local_state");
    assert_eq!(local_json["fresh"], true);
    assert_eq!(local_json["standard_default"]["id"], "next");
    assert_eq!(local_json["pro_default"]["id"], "next-pro");

    // With live API up, prefers `/v1/models`.
    let server = MockCosServer::start(
        "tok_models",
        Arc::new(|req, stream| match req.path.as_str() {
            "/v1/models" => write_json_response(stream, 200, &fresh_models_payload()),
            _ => write_json_response(stream, 404, &json!({"error": "not_found"})),
        }),
    );
    fixture.write_control_credentials(server.port, "tok_models");

    let live_out = fixture.run(&[
        "cos",
        "models",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(live_out.status.success(), "{:?}", live_out);
    let live_json: Value = serde_json::from_slice(&live_out.stdout).unwrap();
    assert_eq!(live_json["source"], "live_api");
    assert_eq!(live_json["fresh"], true);
}

#[test]
fn ask_dispatches_per_request_model_and_streams_chunked_sse_without_cos_bridge() {
    let fixture = Fixture::new(false);
    // Notice: workers are disabled and defaultModel is empty; `cos ask` does not need them.
    fixture.full_settings(true, true, false, "", "");

    let last_input_id = Arc::new(Mutex::new(String::new()));
    let last_input_bg = Arc::clone(&last_input_id);

    let server = MockCosServer::start(
        "tok_ask_sse",
        Arc::new(move |req, stream| {
            if req.method == "GET" && req.path == "/v1/health" {
                write_json_response(stream, 200, &health_payload(true, true, false));
            } else if req.method == "GET" && req.path == "/v1/models" {
                write_json_response(stream, 200, &fresh_models_payload());
            } else if req.method == "POST" && req.path == "/v1/inputs" {
                let body: Value = serde_json::from_str(&req.body).unwrap();
                let id = body["id"].as_str().unwrap().to_owned();
                *last_input_bg.lock().unwrap() = id.clone();
                write_json_response(
                    stream,
                    202,
                    &json!({
                        "replayed": false,
                        "input": {
                            "id": id,
                            "sessionId": id,
                            "state": "queued",
                            "delivery": "pending",
                            "model": body["model"],
                            "reasoningEffort": body["reasoningEffort"]
                        }
                    }),
                );
            } else if req.method == "GET" && req.path.contains("/events/stream") {
                let id = last_input_bg.lock().unwrap().clone();
                let frames = vec![
                    format!(
                        "id: 1\nevent: user_message\ndata: {}\n\n",
                        json!({"seq":1,"kind":"user_message","inputId":id,"turnId":"turn-1","message":{"text":"q","chars":1,"truncated":false}})
                    ),
                    format!(
                        "id: 2\nevent: assistant_message\ndata: {}\n\n",
                        json!({"seq":2,"kind":"assistant_message","turnId":"turn-1","messageId":"m-1","final":false,"state":"streaming","message":{"text":"Draft","chars":5,"truncated":false}})
                    ),
                    format!(
                        "id: 3\nevent: assistant_message\ndata: {}\n\n",
                        json!({"seq":3,"kind":"assistant_message","turnId":"turn-1","messageId":"m-1","final":true,"state":"final","resolvedModel":"next-resolved","message":{"text":"Final verified answer.","chars":22,"truncated":false}})
                    ),
                    format!(
                        "id: 4\nevent: turn_end\ndata: {}\n\n",
                        json!({"seq":4,"kind":"turn_end","turnId":"turn-1","outcome":"completed"})
                    ),
                ];
                write_chunked_sse_frames(stream, &frames);
            } else if req.method == "GET" && req.path.contains("/events?") {
                write_json_response(
                    stream,
                    200,
                    &json!({"events": [], "total": 4, "nextFrom": 5}),
                );
            } else {
                write_json_response(stream, 404, &json!({"error": "not_found"}));
            }
        }),
    );
    fixture.write_control_credentials(server.port, "tok_ask_sse");

    // 1. Default standard ask with --json.
    let std_out = fixture.run(&[
        "cos",
        "ask",
        "--prompt",
        "Explain the tradeoff.",
        "--json",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(
        std_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&std_out.stderr)
    );
    let std_json: Value = serde_json::from_slice(&std_out.stdout).unwrap();
    assert_eq!(std_json["schema"], "agent-delegate-cos-ask/1");
    assert_eq!(std_json["status"], "completed");
    assert_eq!(std_json["model"], "next");
    assert_eq!(std_json["reasoning_effort"], "xhigh");
    assert_eq!(std_json["is_pro"], false);
    assert_eq!(std_json["resolved_model"], "next-resolved");
    assert_eq!(std_json["answer"], "Final verified answer.");
    assert_eq!(std_json["answer_source"], "control_api");

    // 2. Pro ask via `query` alias prints clean plain text and sends Pro model + effort.
    let pro_out = fixture.run(&[
        "cos",
        "query",
        "--tier",
        "pro",
        "--prompt",
        "Deep Pro research question",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(
        pro_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&pro_out.stderr)
    );
    assert_eq!(
        String::from_utf8(pro_out.stdout).unwrap(),
        "Final verified answer.\n"
    );

    // 3. Explicit Pro model without --allow-pro is refused before any POST /v1/inputs.
    let before_posts = server
        .requests()
        .iter()
        .filter(|r| r.method == "POST" && r.path == "/v1/inputs")
        .count();
    assert_eq!(before_posts, 2);

    let denied = fixture.run(&[
        "cos",
        "ask",
        "--model",
        "next-pro",
        "--prompt",
        "Should be refused",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(!denied.status.success());
    assert!(String::from_utf8(denied.stderr)
        .unwrap()
        .contains("--allow-pro"));

    let posts: Vec<Value> = server
        .requests()
        .iter()
        .filter(|r| r.method == "POST" && r.path == "/v1/inputs")
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect();
    assert_eq!(
        posts.len(),
        2,
        "refused Pro call must not send POST /v1/inputs"
    );
    assert_eq!(posts[0]["model"], "next");
    assert_eq!(posts[0]["reasoningEffort"], "xhigh");
    assert_eq!(posts[1]["model"], "next-pro");
    assert_eq!(posts[1]["reasoningEffort"], "pro");
}

#[test]
fn ask_recovers_untruncated_answer_from_local_session_store() {
    let fixture = Fixture::new(false);
    let fixed_id = "00000000-0000-4000-8000-0000000000aa";
    let full_answer = "A".repeat(6_000);
    let clipped_answer = "A".repeat(4_000);

    // Pre-seed the local session message store file that CoS writes alongside the 4k API clip.
    let msg_dir = fixture
        .data
        .join("sessions")
        .join(fixed_id)
        .join("messages");
    fs::create_dir_all(&msg_dir).unwrap();
    fs::write(
        msg_dir.join("msg-full.json"),
        json!({
            "kind": "assistant_message",
            "messageId": "m-long",
            "seq": 2,
            "final": true,
            "message": {
                "text": full_answer,
                "truncated": false,
                "chars": 6000
            }
        })
        .to_string(),
    )
    .unwrap();

    let clipped_bg = clipped_answer.clone();
    let server = MockCosServer::start(
        "tok_trunc",
        Arc::new(move |req, stream| {
            if req.path == "/v1/health" {
                write_json_response(stream, 200, &health_payload(true, true, false));
            } else if req.path == "/v1/models" {
                write_json_response(stream, 200, &fresh_models_payload());
            } else if req.method == "POST" && req.path == "/v1/inputs" {
                write_json_response(
                    stream,
                    202,
                    &json!({"replayed": false, "input": {"id": fixed_id, "sessionId": fixed_id}}),
                );
            } else if req.path.contains("/events/stream") {
                let frames = vec![
                    format!(
                        "id: 1\nevent: user_message\ndata: {}\n\n",
                        json!({"seq":1,"kind":"user_message","inputId":fixed_id,"turnId":"t-1","message":{"text":"long?","chars":5,"truncated":false}})
                    ),
                    format!(
                        "id: 2\nevent: assistant_message\ndata: {}\n\n",
                        json!({"seq":2,"kind":"assistant_message","turnId":"t-1","messageId":"m-long","final":true,"message":{"text":clipped_bg,"chars":6000,"truncated":true}})
                    ),
                    format!(
                        "id: 3\nevent: turn_end\ndata: {}\n\n",
                        json!({"seq":3,"kind":"turn_end","turnId":"t-1","outcome":"completed"})
                    ),
                ];
                write_chunked_sse_frames(stream, &frames);
            } else {
                write_json_response(
                    stream,
                    200,
                    &json!({"events": [], "total": 3, "nextFrom": 4}),
                );
            }
        }),
    );
    fixture.write_control_credentials(server.port, "tok_trunc");

    let output = fixture.run(&[
        "cos",
        "ask",
        "--input-id",
        fixed_id,
        "--prompt",
        "Give a long answer",
        "--json",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["answer"].as_str().unwrap().len(), 6_000);
    assert_eq!(payload["truncated"], false);
    assert_eq!(payload["answer_source"], "session_store");
}

#[test]
fn ask_supports_session_followup_polling_fallback_and_no_wait() {
    let fixture = Fixture::new(false);
    let prompt_file = fixture.root.join("prompt.md");
    fs::write(&prompt_file, "Follow-up from file").unwrap();

    // Server does NOT advertise `/events/stream`, forcing polling fallback.
    let server = MockCosServer::start(
        "tok_poll",
        Arc::new(|req, stream| {
            if req.path == "/v1/health" {
                write_json_response(stream, 200, &health_payload(true, false, false));
            } else if req.path == "/v1/models" {
                write_json_response(stream, 200, &fresh_models_payload());
            } else if req.method == "GET"
                && req.path == "/v1/sessions/2026-11-29-existing/events?limit=1"
            {
                write_json_response(
                    stream,
                    200,
                    &json!({"events": [{"seq": 9, "kind": "turn_end"}], "total": 10, "nextFrom": 10}),
                );
            } else if req.method == "POST" && req.path == "/v1/inputs" {
                let body: Value = serde_json::from_str(&req.body).unwrap();
                write_json_response(
                    stream,
                    202,
                    &json!({
                        "replayed": false,
                        "input": {
                            "id": body["id"],
                            "sessionId": body["sessionId"].as_str().unwrap_or(body["id"].as_str().unwrap())
                        }
                    }),
                );
            } else if req.method == "GET"
                && req
                    .path
                    .starts_with("/v1/sessions/2026-11-29-existing/events?from=10")
            {
                write_json_response(
                    stream,
                    200,
                    &json!({
                        "events": [
                            {"seq": 10, "kind": "user_message", "turnId": "t-2", "message": {"text": "Follow-up from file", "chars": 19, "truncated": false}},
                            {"seq": 11, "kind": "assistant_message", "turnId": "t-2", "messageId": "m-2", "final": true, "message": {"text": "Follow-up reply", "chars": 15, "truncated": false}},
                            {"seq": 12, "kind": "turn_end", "turnId": "t-2", "outcome": "completed"}
                        ],
                        "total": 13,
                        "nextFrom": 13
                    }),
                );
            } else if req.method == "GET" && req.path.contains("/events?from=13") {
                write_json_response(
                    stream,
                    200,
                    &json!({"events": [], "total": 13, "nextFrom": 13}),
                );
            } else {
                write_json_response(stream, 404, &json!({"error": "not_found"}));
            }
        }),
    );
    fixture.write_control_credentials(server.port, "tok_poll");

    let followup = fixture.run(&[
        "cos",
        "ask",
        "--session-id",
        "2026-11-29-existing",
        "--prompt-file",
        prompt_file.to_str().unwrap(),
        "--json",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(
        followup.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&followup.stderr)
    );
    let payload: Value = serde_json::from_slice(&followup.stdout).unwrap();
    assert_eq!(payload["session_id"], "2026-11-29-existing");
    assert_eq!(payload["answer"], "Follow-up reply");

    // --no-wait admits immediately without waiting for events.
    let nowait = fixture.run(&[
        "cos",
        "ask",
        "--prompt",
        "Async prompt",
        "--no-wait",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert!(nowait.status.success(), "{:?}", nowait);
    let nw_json: Value = serde_json::from_slice(&nowait.stdout).unwrap();
    assert_eq!(nw_json["status"], "admitted");
    assert_eq!(nw_json["model"], "next");
}

#[test]
fn ask_aborts_on_outbox_failure_and_exits_124_on_timeout_without_resending() {
    let fixture = Fixture::new(false);
    let fail_id = "00000000-0000-4000-8000-0000000000bb";
    let timeout_id = "00000000-0000-4000-8000-0000000000cc";

    let server = MockCosServer::start(
        "tok_fail_timeout",
        Arc::new(move |req, stream| {
            if req.path == "/v1/health" {
                write_json_response(stream, 200, &health_payload(true, false, false));
            } else if req.path == "/v1/models" {
                write_json_response(stream, 200, &fresh_models_payload());
            } else if req.method == "POST" && req.path == "/v1/inputs" {
                let body: Value = serde_json::from_str(&req.body).unwrap();
                let id = body["id"].as_str().unwrap();
                write_json_response(
                    stream,
                    202,
                    &json!({"replayed": false, "input": {"id": id, "sessionId": id}}),
                );
            } else if req.path.starts_with("/v1/inputs") {
                write_json_response(
                    stream,
                    200,
                    &json!({
                        "inputs": [
                            {"id": fail_id, "state": "failed", "delivery": "not_sent", "error": "browser tab closed"},
                            {"id": timeout_id, "state": "queued", "delivery": "pending"}
                        ]
                    }),
                );
            } else {
                write_json_response(stream, 404, &json!({"error": "session_not_found"}));
            }
        }),
    );
    fixture.write_control_credentials(server.port, "tok_fail_timeout");

    let failed = fixture.run(&[
        "cos",
        "ask",
        "--input-id",
        fail_id,
        "--prompt",
        "Will fail in outbox",
        "--timeout",
        "10",
        "--json",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert_eq!(failed.status.code(), Some(1));
    let fail_json: Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(fail_json["status"], "error");
    assert!(fail_json["error"]
        .as_str()
        .unwrap()
        .contains("browser tab closed"));

    let timed_out = fixture.run(&[
        "cos",
        "ask",
        "--input-id",
        timeout_id,
        "--prompt",
        "Will time out",
        "--timeout",
        "1",
        "--json",
        "--data-dir",
        fixture.data.to_str().unwrap(),
    ]);
    assert_eq!(timed_out.status.code(), Some(124));
    let to_json: Value = serde_json::from_slice(&timed_out.stdout).unwrap();
    assert_eq!(to_json["status"], "timeout");
    assert_eq!(to_json["input_id"], timeout_id);
    assert_eq!(to_json["session_id"], timeout_id);
    assert!(to_json["recovery"]
        .as_str()
        .unwrap()
        .contains("Do not resend"));

    // Verify neither case ever double-sent POST /v1/inputs.
    let timeout_posts = server
        .requests()
        .iter()
        .filter(|r| r.method == "POST" && r.path == "/v1/inputs" && r.body.contains(timeout_id))
        .count();
    assert_eq!(timeout_posts, 1);
}

// ---------------------------------------------------------------------------
// Gap 4: Subcommand `--help` and `guide cos` shim boundary documentation
// ---------------------------------------------------------------------------

#[test]
fn cos_help_subcommand_help_and_guide_document_usage_and_shim_boundary() {
    let fixture = Fixture::new(false);

    let root_help = fixture.run(&["cos", "--help"]);
    assert!(root_help.status.success());
    let text = String::from_utf8(root_help.stdout).unwrap();
    for sub in ["preflight", "health", "models", "ask", "delegate"] {
        assert!(text.contains(sub), "cos --help missing {sub}: {text}");
    }
    assert!(text.contains("protocol shim"), "{text}");

    let ask_help = fixture.run(&["cos", "ask", "--help"]);
    assert!(ask_help.status.success());
    let ask_text = String::from_utf8(ask_help.stdout).unwrap();
    for flag in ["--prompt", "--allow-pro", "--tier", "--model", "--timeout"] {
        assert!(
            ask_text.contains(flag),
            "cos ask --help missing {flag}: {ask_text}"
        );
    }

    let guide = fixture.run(&["guide", "cos"]);
    assert!(guide.status.success());
    let guide_text = String::from_utf8(guide.stdout).unwrap();
    assert!(guide_text.contains("cos preflight"), "{guide_text}");
    assert!(guide_text.contains("cos ask"), "{guide_text}");
    assert!(guide_text.contains("--allow-pro"), "{guide_text}");
    assert!(guide_text.contains("bridge_error"), "{guide_text}");
}

//! Bounded loopback HTTP/1.1 and SSE client for Chat On Steroids's Local control API.
//!
//! Connects exclusively to `127.0.0.1` using credentials read from CoS's
//! `control-api/` folder, never sends an `Origin` header, and bounds header,
//! JSON body, and SSE frame sizes.

use anyhow::{bail, Context, Result};
use serde_json::Value;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Upper bound on credential files (`endpoint.json` and `token`).
const MAX_CREDENTIAL_BYTES: usize = 4_096;
/// Upper bound on HTTP response header blocks.
const MAX_HEADER_BYTES: usize = 64 * 1024;
/// Upper bound on JSON responses from the loopback control API.
const MAX_JSON_BYTES: usize = 4 * 1024 * 1024;
/// Upper bound on a single SSE event frame.
const MAX_SSE_FRAME_BYTES: usize = 1024 * 1024;
/// Upper bound on a chunked transfer size line.
const MAX_CHUNK_LINE_BYTES: usize = 1_024;
/// Maximum socket read slice while streaming SSE, so deadlines and watchdogs stay responsive.
const SSE_READ_SLICE: Duration = Duration::from_millis(1_200);

/// CoS Local control API loopback credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlCredentials {
    pub port: u16,
    pub token: String,
}

/// Outcome of loading `<data-dir>/control-api/{endpoint.json,token}`.
#[derive(Debug, Clone)]
pub enum CredentialStatus {
    Ready(ControlCredentials),
    Disabled {
        endpoint_present: bool,
        token_present: bool,
        reason: String,
    },
    Invalid {
        endpoint_present: bool,
        token_present: bool,
        reason: String,
    },
}

/// Machine-readable error from a loopback HTTP request.
#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: Option<u16>,
    pub code: String,
    pub detail: Option<String>,
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.detail {
            Some(detail) if !detail.is_empty() => write!(f, "{}: {}", self.code, detail),
            _ => write!(f, "{}", self.code),
        }
    }
}

impl std::error::Error for ApiError {}

/// One parsed JSON SSE event from CoS's event stream.
#[derive(Debug, Clone)]
pub struct SseEvent {
    pub id: Option<u64>,
    pub event_type: Option<String>,
    pub data: Value,
}

/// Caller flow-control decision after processing an SSE event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SseControl {
    Continue,
    Stop,
}

/// Reason an SSE read returned cleanly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseEnd {
    StoppedByCaller,
    ServerEnd { reason: String },
    Eof,
    Deadline,
}

/// Read a bounded regular file so FIFOs or oversized files never block reads.
pub fn read_bounded_file(path: &Path, max_bytes: usize) -> io::Result<Vec<u8>> {
    let metadata = fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a regular file", path.display()),
        ));
    }
    let file = File::open(path)?;
    let mut buf = Vec::new();
    let read = file.take((max_bytes + 1) as u64).read_to_end(&mut buf)?;
    if read > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} exceeds {} bytes", path.display(), max_bytes),
        ));
    }
    Ok(buf)
}

/// Validate a lowercase UUID (v1-v8, RFC 4122 variant) matching CoS's `lowerUuid`.
pub fn is_lower_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, &b) in bytes.iter().enumerate() {
        match idx {
            8 | 13 | 18 | 23 => {
                if b != b'-' {
                    return false;
                }
            }
            14 => {
                if !(b'1'..=b'8').contains(&b) {
                    return false;
                }
            }
            19 => {
                if !matches!(b, b'8' | b'9' | b'a' | b'b') {
                    return false;
                }
            }
            _ => {
                if !matches!(b, b'0'..=b'9' | b'a'..=b'f') {
                    return false;
                }
            }
        }
    }
    true
}

/// Validate a CoS session ID (`^[0-9a-z-]{8,64}$`).
pub fn is_valid_session_id(value: &str) -> bool {
    (8..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'z' | b'-'))
}

/// Validate a CoS Local control API bearer token (`^[A-Za-z0-9_-]{1,256}$`).
pub fn is_valid_token(value: &str) -> bool {
    (1..=256).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Generate a fresh lowercase UUIDv4 from OS randomness.
pub fn generate_uuid_v4() -> Result<String> {
    let mut bytes = [0u8; 16];
    let mut rng = File::open("/dev/urandom").context("open /dev/urandom for UUID generation")?;
    rng.read_exact(&mut bytes)
        .context("read entropy for UUID generation")?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    ))
}

/// Inspect `<data-dir>/control-api/{endpoint.json,token}` without failing on absence.
pub fn inspect_credentials(data_dir: &Path) -> CredentialStatus {
    let control_dir = data_dir.join("control-api");
    let endpoint_path = control_dir.join("endpoint.json");
    let token_path = control_dir.join("token");
    let endpoint_present = endpoint_path.exists();
    let token_present = token_path.exists();

    if !endpoint_present || !token_present {
        let missing = match (endpoint_present, token_present) {
            (false, false) => "control-api/endpoint.json and control-api/token are absent",
            (false, true) => "control-api/endpoint.json is absent",
            (true, false) => "control-api/token is absent",
            (true, true) => unreachable!(),
        };
        return CredentialStatus::Disabled {
            endpoint_present,
            token_present,
            reason: format!(
                "control_api_disabled: {missing}; enable Local control API in CoS Settings → General → For developers"
            ),
        };
    }

    let endpoint_bytes = match read_bounded_file(&endpoint_path, MAX_CREDENTIAL_BYTES) {
        Ok(bytes) => bytes,
        Err(error) => {
            return CredentialStatus::Invalid {
                endpoint_present,
                token_present,
                reason: format!("cannot read {}: {error}", endpoint_path.display()),
            };
        }
    };
    let endpoint: Value = match serde_json::from_slice(&endpoint_bytes) {
        Ok(value) => value,
        Err(error) => {
            return CredentialStatus::Invalid {
                endpoint_present,
                token_present,
                reason: format!("invalid JSON in {}: {error}", endpoint_path.display()),
            };
        }
    };
    let protocol = endpoint.get("protocol").and_then(Value::as_u64);
    let port = endpoint
        .get("port")
        .and_then(Value::as_u64)
        .filter(|&p| (1..=65535).contains(&p))
        .map(|p| p as u16);
    if protocol != Some(1) {
        return CredentialStatus::Invalid {
            endpoint_present,
            token_present,
            reason: "unsupported_endpoint: CoS control API protocol is not 1".to_owned(),
        };
    }
    let Some(port) = port else {
        return CredentialStatus::Invalid {
            endpoint_present,
            token_present,
            reason: "unsupported_endpoint: CoS control API port is missing or out of range"
                .to_owned(),
        };
    };

    let token_bytes = match read_bounded_file(&token_path, MAX_CREDENTIAL_BYTES) {
        Ok(bytes) => bytes,
        Err(error) => {
            return CredentialStatus::Invalid {
                endpoint_present,
                token_present,
                reason: format!("cannot read {}: {error}", token_path.display()),
            };
        }
    };
    let token = match String::from_utf8(token_bytes) {
        Ok(text) => text.trim().to_owned(),
        Err(_) => {
            return CredentialStatus::Invalid {
                endpoint_present,
                token_present,
                reason: "invalid_token: token file is not valid UTF-8".to_owned(),
            };
        }
    };
    if !is_valid_token(&token) {
        return CredentialStatus::Invalid {
            endpoint_present,
            token_present,
            reason: "invalid_token: CoS control API token does not match expected format"
                .to_owned(),
        };
    }

    CredentialStatus::Ready(ControlCredentials { port, token })
}

/// Load credentials or fail with an actionable message.
pub fn require_credentials(data_dir: &Path) -> Result<ControlCredentials> {
    match inspect_credentials(data_dir) {
        CredentialStatus::Ready(creds) => Ok(creds),
        CredentialStatus::Disabled { reason, .. } | CredentialStatus::Invalid { reason, .. } => {
            bail!("{reason}")
        }
    }
}

/// Loopback client for CoS's Local control API.
#[derive(Debug, Clone)]
pub struct ControlClient {
    creds: ControlCredentials,
}

impl ControlClient {
    pub fn new(creds: ControlCredentials) -> Self {
        Self { creds }
    }

    pub fn port(&self) -> u16 {
        self.creds.port
    }

    fn connect(&self, timeout: Duration) -> Result<TcpStream, ApiError> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.creds.port);
        let stream = TcpStream::connect_timeout(&addr, timeout).map_err(|error| ApiError {
            status: None,
            code: "connection_lost".to_owned(),
            detail: Some(format!(
                "cannot connect to CoS Local control API at 127.0.0.1:{}: {error}",
                self.creds.port
            )),
        })?;
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));
        Ok(stream)
    }

    /// Perform a GET request and parse its JSON body.
    pub fn get_json(&self, path: &str, timeout: Duration) -> Result<Value, ApiError> {
        let (_, value) = self.request_json("GET", path, None, timeout)?;
        Ok(value)
    }

    /// Perform a POST request with a JSON body and return `(status_code, parsed_json)`.
    pub fn post_json(
        &self,
        path: &str,
        body: &Value,
        timeout: Duration,
    ) -> Result<(u16, Value), ApiError> {
        let encoded = serde_json::to_vec(body).map_err(|error| ApiError {
            status: None,
            code: "invalid_request".to_owned(),
            detail: Some(error.to_string()),
        })?;
        self.request_json("POST", path, Some(&encoded), timeout)
    }

    fn request_json(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        timeout: Duration,
    ) -> Result<(u16, Value), ApiError> {
        let mut stream = self.connect(timeout)?;
        write_http_request(
            &mut stream,
            method,
            path,
            self.creds.port,
            &self.creds.token,
            "application/json",
            body,
        )?;
        let mut reader = BufReader::new(stream);
        let head = read_response_head(&mut reader)?;
        let bytes = read_response_body(&mut reader, &head, MAX_JSON_BYTES)?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| ApiError {
            status: Some(head.status),
            code: "invalid_response".to_owned(),
            detail: Some(format!("non-JSON body from {method} {path}")),
        })?;
        if !(200..300).contains(&head.status) {
            return Err(api_error_from_body(head.status, &value));
        }
        Ok((head.status, value))
    }

    /// Open a Server-Sent Events stream and yield parsed JSON events until end or deadline.
    pub fn stream_sse(
        &self,
        path: &str,
        deadline: Instant,
        on_event: impl FnMut(SseEvent) -> SseControl,
    ) -> Result<SseEnd, ApiError> {
        self.stream_sse_with_tick(path, deadline, on_event, || SseControl::Continue)
    }

    /// Open a Server-Sent Events stream, yielding parsed JSON events to `on_event`
    /// and invoking `on_tick` on every read-slice timeout, idle keepalive comment
    /// (`: ...`), and periodic streaming interval so watchdogs never sit blind.
    pub fn stream_sse_with_tick(
        &self,
        path: &str,
        deadline: Instant,
        mut on_event: impl FnMut(SseEvent) -> SseControl,
        mut on_tick: impl FnMut() -> SseControl,
    ) -> Result<SseEnd, ApiError> {
        let now = Instant::now();
        if now >= deadline {
            return Ok(SseEnd::Deadline);
        }
        let connect_timeout = (deadline - now).min(Duration::from_secs(10));
        let mut stream = self.connect(connect_timeout)?;
        write_http_request(
            &mut stream,
            "GET",
            path,
            self.creds.port,
            &self.creds.token,
            "text/event-stream",
            None,
        )?;
        let header_timeout = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(10))
            .max(Duration::from_millis(50));
        let _ = stream.set_read_timeout(Some(header_timeout));

        let mut reader = BufReader::new(stream);
        let head = read_response_head(&mut reader)?;
        if head.status != 200 {
            let bytes = read_response_body(&mut reader, &head, MAX_JSON_BYTES).unwrap_or_default();
            if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                return Err(api_error_from_body(head.status, &value));
            }
            return Err(ApiError {
                status: Some(head.status),
                code: format!("http_{}", head.status),
                detail: None,
            });
        }
        let is_sse = head
            .content_type
            .as_deref()
            .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("text/event-stream"));
        if !is_sse {
            return Err(ApiError {
                status: Some(head.status),
                code: "invalid_stream".to_owned(),
                detail: Some("response content-type is not text/event-stream".to_owned()),
            });
        }

        let stream_ref = reader.get_ref().try_clone().map_err(|error| ApiError {
            status: None,
            code: "connection_lost".to_owned(),
            detail: Some(error.to_string()),
        })?;
        if head.chunked {
            let mut chunked = BufReader::new(ChunkedReader::new(reader));
            read_sse_loop(
                &mut chunked,
                &stream_ref,
                deadline,
                &mut on_event,
                &mut on_tick,
            )
        } else {
            read_sse_loop(
                &mut reader,
                &stream_ref,
                deadline,
                &mut on_event,
                &mut on_tick,
            )
        }
    }
}

fn write_http_request(
    stream: &mut TcpStream,
    method: &str,
    path: &str,
    port: u16,
    token: &str,
    accept: &str,
    body: Option<&[u8]>,
) -> Result<(), ApiError> {
    let mut header = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {token}\r\nAccept: {accept}\r\nConnection: close\r\n"
    );
    if let Some(payload) = body {
        header.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        ));
    }
    header.push_str("\r\n");
    stream
        .write_all(header.as_bytes())
        .and_then(|()| match body {
            Some(payload) => stream.write_all(payload),
            None => Ok(()),
        })
        .and_then(|()| stream.flush())
        .map_err(|error| ApiError {
            status: None,
            code: "connection_lost".to_owned(),
            detail: Some(format!("write failed: {error}")),
        })
}

#[derive(Debug)]
struct ResponseHead {
    status: u16,
    content_length: Option<usize>,
    chunked: bool,
    content_type: Option<String>,
}

fn read_response_head<R: BufRead>(reader: &mut R) -> Result<ResponseHead, ApiError> {
    let mut total = 0usize;
    let mut status_line = String::new();
    let n = reader.read_line(&mut status_line).map_err(map_io_error)?;
    if n == 0 {
        return Err(ApiError {
            status: None,
            code: "connection_lost".to_owned(),
            detail: Some("empty HTTP response".to_owned()),
        });
    }
    total += n;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| ApiError {
            status: None,
            code: "invalid_response".to_owned(),
            detail: Some("malformed HTTP status line".to_owned()),
        })?;

    let mut content_length = None;
    let mut chunked = false;
    let mut content_type = None;

    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).map_err(map_io_error)?;
        if n == 0 {
            return Err(ApiError {
                status: Some(status),
                code: "invalid_response".to_owned(),
                detail: Some("EOF while reading HTTP headers".to_owned()),
            });
        }
        total += n;
        if total > MAX_HEADER_BYTES {
            return Err(ApiError {
                status: Some(status),
                code: "response_too_large".to_owned(),
                detail: Some("HTTP headers exceed maximum size".to_owned()),
            });
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            let name_lower = name.trim().to_ascii_lowercase();
            let val = value.trim();
            match name_lower.as_str() {
                "content-length" => {
                    content_length = val.parse::<usize>().ok();
                }
                "transfer-encoding" => {
                    if val
                        .split(',')
                        .any(|part| part.trim().eq_ignore_ascii_case("chunked"))
                    {
                        chunked = true;
                    }
                }
                "content-type" => {
                    content_type = Some(val.to_owned());
                }
                _ => {}
            }
        }
    }

    Ok(ResponseHead {
        status,
        content_length,
        chunked,
        content_type,
    })
}

fn read_response_body<R: BufRead>(
    reader: &mut R,
    head: &ResponseHead,
    max_bytes: usize,
) -> Result<Vec<u8>, ApiError> {
    if head.chunked {
        let mut chunked = ChunkedReader::new(reader);
        return read_capped(&mut chunked, max_bytes, head.status);
    }
    if let Some(len) = head.content_length {
        if len > max_bytes {
            return Err(ApiError {
                status: Some(head.status),
                code: "response_too_large".to_owned(),
                detail: Some(format!("content-length {len} exceeds {max_bytes}")),
            });
        }
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).map_err(map_io_error)?;
        return Ok(buf);
    }
    read_capped(reader, max_bytes, head.status)
}

fn read_capped<R: Read>(
    reader: &mut R,
    max_bytes: usize,
    status: u16,
) -> Result<Vec<u8>, ApiError> {
    let mut buf = Vec::new();
    let n = reader
        .by_ref()
        .take((max_bytes + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(map_io_error)?;
    if n > max_bytes {
        return Err(ApiError {
            status: Some(status),
            code: "response_too_large".to_owned(),
            detail: Some(format!("response exceeds {max_bytes} bytes")),
        });
    }
    Ok(buf)
}

fn read_sse_loop<R: BufRead>(
    reader: &mut R,
    socket: &TcpStream,
    deadline: Instant,
    on_event: &mut impl FnMut(SseEvent) -> SseControl,
    on_tick: &mut impl FnMut() -> SseControl,
) -> Result<SseEnd, ApiError> {
    let mut line = String::new();
    let mut frame_bytes = 0usize;
    let mut event_name: Option<String> = None;
    let mut event_id: Option<String> = None;
    let mut data_lines: Vec<String> = Vec::new();
    let mut last_tick = Instant::now();

    loop {
        let now = Instant::now();
        if now >= deadline {
            return Ok(SseEnd::Deadline);
        }
        let slice = (deadline - now)
            .min(SSE_READ_SLICE)
            .max(Duration::from_millis(25));
        let _ = socket.set_read_timeout(Some(slice));

        match reader.read_line(&mut line) {
            Ok(0) => {
                if !data_lines.is_empty() {
                    if let Some(end) = dispatch_sse_frame(
                        &mut event_name,
                        &mut event_id,
                        &mut data_lines,
                        on_event,
                    )? {
                        return Ok(end);
                    }
                }
                return Ok(SseEnd::Eof);
            }
            Ok(n) => {
                frame_bytes += n;
                if frame_bytes > MAX_SSE_FRAME_BYTES {
                    return Err(ApiError {
                        status: Some(200),
                        code: "frame_too_large".to_owned(),
                        detail: Some("SSE frame exceeded maximum size".to_owned()),
                    });
                }
                // Wait until we have a complete line ending in '\n' (in case a prior timeout left partial bytes).
                if !line.ends_with('\n') {
                    continue;
                }
                let trimmed = line.trim_end_matches(['\r', '\n']);
                if trimmed.is_empty() {
                    frame_bytes = 0;
                    if !data_lines.is_empty() {
                        if let Some(end) = dispatch_sse_frame(
                            &mut event_name,
                            &mut event_id,
                            &mut data_lines,
                            on_event,
                        )? {
                            return Ok(end);
                        }
                    } else {
                        event_name = None;
                        event_id = None;
                    }
                    if last_tick.elapsed() >= SSE_READ_SLICE {
                        last_tick = Instant::now();
                        if on_tick() == SseControl::Stop {
                            return Ok(SseEnd::StoppedByCaller);
                        }
                    }
                } else if trimmed.starts_with(':') {
                    // SSE comment / keepalive line (e.g. `: keep-alive`): never accumulate frame_bytes
                    // across comments and always wake the watchdog tick callback.
                    if data_lines.is_empty() {
                        frame_bytes = 0;
                    }
                    line.clear();
                    last_tick = Instant::now();
                    if on_tick() == SseControl::Stop {
                        return Ok(SseEnd::StoppedByCaller);
                    }
                    continue;
                } else {
                    if let Some(rest) = trimmed.strip_prefix("data:") {
                        data_lines.push(rest.strip_prefix(' ').unwrap_or(rest).to_owned());
                    } else if let Some(rest) = trimmed.strip_prefix("event:") {
                        event_name = Some(rest.trim().to_owned());
                    } else if let Some(rest) = trimmed.strip_prefix("id:") {
                        event_id = Some(rest.trim().to_owned());
                    }
                }
                line.clear();
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                if Instant::now() >= deadline {
                    return Ok(SseEnd::Deadline);
                }
                last_tick = Instant::now();
                if on_tick() == SseControl::Stop {
                    return Ok(SseEnd::StoppedByCaller);
                }
                continue;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(map_io_error(error)),
        }
    }
}

fn dispatch_sse_frame(
    event_name: &mut Option<String>,
    event_id: &mut Option<String>,
    data_lines: &mut Vec<String>,
    on_event: &mut impl FnMut(SseEvent) -> SseControl,
) -> Result<Option<SseEnd>, ApiError> {
    let ev = event_name.take();
    let id_raw = event_id.take();
    let joined = data_lines.join("\n");
    data_lines.clear();

    let value: Value = serde_json::from_str(&joined).map_err(|_| ApiError {
        status: Some(200),
        code: "invalid_stream".to_owned(),
        detail: Some("malformed JSON payload in SSE frame".to_owned()),
    })?;

    if ev.as_deref() == Some("end") {
        let reason = value
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned();
        return Ok(Some(SseEnd::ServerEnd { reason }));
    }

    let id = id_raw.as_deref().and_then(|s| s.parse::<u64>().ok());
    let control = on_event(SseEvent {
        id,
        event_type: ev,
        data: value,
    });
    if control == SseControl::Stop {
        return Ok(Some(SseEnd::StoppedByCaller));
    }
    Ok(None)
}

fn api_error_from_body(status: u16, value: &Value) -> ApiError {
    let raw_code = value.get("error").and_then(Value::as_str);
    let code = match raw_code {
        Some(c)
            if (1..=80).contains(&c.len())
                && c.bytes()
                    .all(|b| b.is_ascii_lowercase() || b == b'_' || b.is_ascii_digit()) =>
        {
            c.to_owned()
        }
        _ => format!("http_{status}"),
    };
    let detail = value
        .get("detail")
        .and_then(Value::as_str)
        .map(|s| s.chars().take(300).collect::<String>());
    ApiError {
        status: Some(status),
        code,
        detail,
    }
}

fn map_io_error(error: io::Error) -> ApiError {
    let code = match error.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => "request_timeout",
        io::ErrorKind::InvalidData => "invalid_response",
        _ => "connection_lost",
    };
    ApiError {
        status: None,
        code: code.to_owned(),
        detail: Some(error.to_string()),
    }
}

/// Resumable HTTP/1.1 `Transfer-Encoding: chunked` decoder that tolerates
/// socket `WouldBlock` / `TimedOut` interruptions without corrupting state.
struct ChunkedReader<R> {
    inner: R,
    state: ChunkState,
}

enum ChunkState {
    ReadingSize(Vec<u8>),
    ReadingData(usize),
    ReadingDataCrLf(Vec<u8>),
    ReadingTrailers(Vec<u8>),
    Done,
}

impl<R: BufRead> ChunkedReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            state: ChunkState::ReadingSize(Vec::new()),
        }
    }

    fn read_line_resumable(inner: &mut R, buf: &mut Vec<u8>) -> io::Result<bool> {
        loop {
            let available = inner.fill_buf()?;
            if available.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF in chunked stream",
                ));
            }
            if let Some(pos) = available.iter().position(|&b| b == b'\n') {
                let take = pos + 1;
                if buf.len() + take > MAX_CHUNK_LINE_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "chunk header line too long",
                    ));
                }
                buf.extend_from_slice(&available[..take]);
                inner.consume(take);
                return Ok(true);
            }
            let len = available.len();
            if buf.len() + len > MAX_CHUNK_LINE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "chunk header line too long",
                ));
            }
            buf.extend_from_slice(available);
            inner.consume(len);
        }
    }
}

impl<R: BufRead> Read for ChunkedReader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            match &mut self.state {
                ChunkState::Done => return Ok(0),
                ChunkState::ReadingSize(line_buf) => {
                    Self::read_line_resumable(&mut self.inner, line_buf)?;
                    let line = std::str::from_utf8(line_buf).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 chunk size")
                    })?;
                    let hex_part = line
                        .trim_end_matches(['\r', '\n'])
                        .split(';')
                        .next()
                        .unwrap_or("")
                        .trim();
                    let size = usize::from_str_radix(hex_part, 16).map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid chunk size: {hex_part:?}"),
                        )
                    })?;
                    if size == 0 {
                        self.state = ChunkState::ReadingTrailers(Vec::new());
                    } else {
                        self.state = ChunkState::ReadingData(size);
                    }
                }
                ChunkState::ReadingData(remaining) => {
                    let want = (*remaining).min(out.len());
                    let n = self.inner.read(&mut out[..want])?;
                    if n == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "unexpected EOF inside chunk body",
                        ));
                    }
                    *remaining -= n;
                    if *remaining == 0 {
                        self.state = ChunkState::ReadingDataCrLf(Vec::new());
                    }
                    return Ok(n);
                }
                ChunkState::ReadingDataCrLf(crlf_buf) => {
                    Self::read_line_resumable(&mut self.inner, crlf_buf)?;
                    if !crlf_buf.trim_ascii().is_empty() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "missing CRLF after chunk payload",
                        ));
                    }
                    self.state = ChunkState::ReadingSize(Vec::new());
                }
                ChunkState::ReadingTrailers(trailer_buf) => {
                    Self::read_line_resumable(&mut self.inner, trailer_buf)?;
                    let is_empty = trailer_buf.iter().all(|&b| b == b'\r' || b == b'\n');
                    trailer_buf.clear();
                    if is_empty {
                        self.state = ChunkState::Done;
                        return Ok(0);
                    }
                }
            }
        }
    }
}

/// Resolve the default CoS user-data directory when `--data-dir` is omitted.
pub fn resolve_data_dir(explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(directory) = explicit {
        return Ok(directory.to_path_buf());
    }
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")));
    Ok(config_home
        .context(
            "CoS user-data directory is unknown: set HOME or XDG_CONFIG_HOME, or pass --data-dir",
        )?
        .join("chat-on-steroids"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    struct YieldingReader {
        chunks: Vec<Result<Vec<u8>, io::ErrorKind>>,
        idx: usize,
        offset: usize,
    }

    impl Read for YieldingReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.idx >= self.chunks.len() {
                return Ok(0);
            }
            match &self.chunks[self.idx] {
                Err(kind) => {
                    let kind = *kind;
                    self.idx += 1;
                    Err(io::Error::new(kind, "simulated timeout"))
                }
                Ok(data) => {
                    let avail = &data[self.offset..];
                    let n = avail.len().min(buf.len());
                    buf[..n].copy_from_slice(&avail[..n]);
                    self.offset += n;
                    if self.offset >= data.len() {
                        self.idx += 1;
                        self.offset = 0;
                    }
                    Ok(n)
                }
            }
        }
    }

    #[test]
    fn chunked_reader_decodes_multi_chunk_payload_and_resumes_after_timeout() {
        let reader = BufReader::new(YieldingReader {
            chunks: vec![
                Ok(b"5\r\nhel".to_vec()),
                Err(io::ErrorKind::WouldBlock),
                Ok(b"lo\r\n6;ext=1\r\n world\r\n0\r\n\r\n".to_vec()),
            ],
            idx: 0,
            offset: 0,
        });
        let mut decoded = ChunkedReader::new(reader);
        let mut out = Vec::new();
        let mut tmp = [0u8; 4];
        loop {
            match decoded.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => out.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        assert_eq!(out, b"hello world");
    }

    #[test]
    fn uuid_v4_generator_matches_cos_lower_uuid_rules() {
        let a = generate_uuid_v4().unwrap();
        let b = generate_uuid_v4().unwrap();
        assert!(is_lower_uuid(&a), "{a}");
        assert!(is_lower_uuid(&b), "{b}");
        assert_ne!(a, b);
        assert!(!is_lower_uuid(&a.to_ascii_uppercase()));
    }

    #[test]
    fn read_response_head_parses_chunked_and_content_type() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n";
        let mut cursor = Cursor::new(&raw[..]);
        let head = read_response_head(&mut cursor).unwrap();
        assert_eq!(head.status, 200);
        assert!(head.chunked);
        assert_eq!(
            head.content_type.as_deref(),
            Some("text/event-stream; charset=utf-8")
        );
    }
}

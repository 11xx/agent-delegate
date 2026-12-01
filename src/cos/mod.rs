//! Optional bridge to Chat On Steroids's Local control API and worker broker.
//!
//! CoS owns browser sessions, model discovery, and worker state. Worker
//! commands (`delegate`, `message`, `agents`, `reports`, `ack`, `sessions`,
//! `session`, `updates`, `inputs`) forward to the separately installed
//! `cos-bridge` CLI, while `preflight`, `models`, and single-shot `ask` speak
//! directly to CoS's loopback Local control API and local settings files.

pub mod acp;
pub mod ask;
pub mod http;
pub mod policy;
pub mod preflight;

use anyhow::{bail, Context, Result};
use clap::{ArgGroup, Args, Subcommand};
use serde_json::Value;
use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub use ask::AskOptions;
pub use policy::{CosTier, ModelSelection};
pub use preflight::PreflightScope;

const COS_AFTER_HELP: &str = "CoS sessions and workers belong to CoS's browser broker, not agent-delegate's run store. See `agent-delegate guide cos`, docs/manual.md, and skills/cos-bridge/SKILL.md. `cos-bridge` is an external JSON-lines protocol shim and does not support `--help`; use `agent-delegate cos <subcommand> --help` instead. This command never installs cos-bridge, registers Arc changes, or routes a subscription model.";

/// CLI arguments for `agent-delegate cos`.
#[derive(Debug, Args)]
#[command(after_help = COS_AFTER_HELP)]
pub struct CosArgs {
    /// CoS user-data folder, when it is not in its usual location.
    #[arg(long, global = true, value_name = "DIR")]
    pub data_dir: Option<PathBuf>,
    #[command(subcommand)]
    pub command: CosCommand,
}

/// Shared tier/model selection flags for `preflight`, `health --preflight`, `delegate`, and `ask`.
#[derive(Debug, Clone, Default, Args)]
pub struct CosPolicyArgs {
    /// Model tier policy: `standard` (first non-Pro xhigh) or `pro` (explicit Pro-tier opt-in).
    #[arg(long, value_enum, value_name = "TIER")]
    pub tier: Option<CosTier>,
    /// Explicitly authorize Pro-tier models or reasoning.
    #[arg(long)]
    pub allow_pro: bool,
    /// Specific model ID, alias, or label from CoS's observed ChatGPT catalog.
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,
    /// Specific reasoning effort offered by the selected model (e.g. `xhigh`, `high`, `pro`).
    #[arg(long, value_name = "EFFORT")]
    pub effort: Option<String>,
}

impl CosPolicyArgs {
    pub fn to_selection(&self) -> ModelSelection {
        ModelSelection {
            tier: self.tier,
            allow_pro: self.allow_pro,
            model: self.model.clone(),
            effort: self.effort.clone(),
        }
    }
}

/// Arguments for `agent-delegate cos acp`.
#[derive(Debug, Args)]
pub struct CosAcpArgs {
    #[command(subcommand)]
    pub action: Option<CosAcpAction>,
}

/// Subcommands under `agent-delegate cos acp`.
#[derive(Debug, Subcommand)]
pub enum CosAcpAction {
    /// Print the T3 Code `acpRegistry` local provider JSON entry for `agent-delegate cos acp`.
    T3Provider,
}

/// Subcommands under `agent-delegate cos`.
#[derive(Debug, Subcommand)]
pub enum CosCommand {
    /// Serve ACP v1 over stdin/stdout backed by CoS's Local control API (or print T3 provider config).
    Acp(CosAcpArgs),
    /// Check all CoS prerequisites in a single pass and print exact UI steps needed.
    Preflight {
        /// Which workflow readiness determines exit status (`all`, `read`, `ask`, `delegate`).
        #[arg(long, value_enum, default_value_t = PreflightScope::All, value_name = "SCOPE")]
        scope: PreflightScope,
        #[command(flatten)]
        policy: CosPolicyArgs,
    },
    /// Probe CoS Local control API health; automatically attaches local preflight on failure or with --preflight.
    Health {
        /// Always run and attach the full single-pass local preflight report.
        #[arg(long)]
        preflight: bool,
        /// Readiness scope for exit code when --preflight is set.
        #[arg(long, value_enum, default_value_t = PreflightScope::All, value_name = "SCOPE")]
        scope: PreflightScope,
        #[command(flatten)]
        policy: CosPolicyArgs,
    },
    /// Probe CoS runtime status; automatically attaches local preflight on failure or with --preflight.
    Status {
        /// Always run and attach the full single-pass local preflight report.
        #[arg(long)]
        preflight: bool,
        /// Readiness scope for exit code when --preflight is set.
        #[arg(long, value_enum, default_value_t = PreflightScope::All, value_name = "SCOPE")]
        scope: PreflightScope,
        #[command(flatten)]
        policy: CosPolicyArgs,
    },
    /// List ChatGPT models observed by CoS (live `/v1/models` with local catalog fallback).
    Models,
    /// Send a single-shot prompt to ChatGPT via CoS's Local control API and collect its reply.
    ///
    /// Uses `POST /v1/inputs` with per-request model and reasoning selection, so
    /// it does not require Workers or changing CoS's global default sub-agent model.
    #[command(
        visible_alias = "query",
        group = ArgGroup::new("prompt_source").required(true).args(["prompt", "prompt_file"])
    )]
    Ask {
        /// Prompt text to send to ChatGPT.
        #[arg(long, value_name = "TEXT")]
        prompt: Option<String>,
        /// Read prompt text from a file, or `-` for stdin.
        #[arg(long, value_name = "FILE")]
        prompt_file: Option<PathBuf>,
        #[command(flatten)]
        policy: CosPolicyArgs,
        /// Omit `model` and `reasoningEffort` so ChatGPT uses its active picker setting without switching models.
        #[arg(long, conflicts_with_all = ["tier", "model", "effort"])]
        use_chatgpt_default: bool,
        /// Continue an existing CoS chat session instead of opening a new chat.
        #[arg(long, value_name = "ID", conflicts_with = "project_id")]
        session_id: Option<String>,
        /// Start a new chat inside a CoS project UUID.
        #[arg(long, value_name = "UUID", conflicts_with = "session_id")]
        project_id: Option<String>,
        /// Caller-supplied lowercase UUID for idempotent retry.
        #[arg(long, value_name = "UUID")]
        input_id: Option<String>,
        /// Consent to interrupting an active answer when continuing `--session-id`.
        #[arg(long)]
        interrupt: bool,
        /// Maximum seconds to wait for the reply (default: 300s standard, 900s Pro).
        #[arg(long, value_name = "SECS")]
        timeout: Option<u64>,
        /// Maximum seconds to wait for pre-delivery submission before failing fast (default: 90s).
        #[arg(long, value_name = "SECS")]
        delivery_timeout: Option<u64>,
        /// Admit the prompt and return immediately with JSON metadata instead of waiting.
        #[arg(long)]
        no_wait: bool,
        /// Emit structured JSON (`agent-delegate-cos-ask/1`) instead of plain answer text.
        #[arg(long)]
        json: bool,
    },
    /// Spawn one to eight CoS broker workers after verifying CoS's worker model policy.
    Delegate {
        /// JSON request file accepted by `cos-bridge delegate`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
        #[command(flatten)]
        policy: CosPolicyArgs,
    },
    /// Send follow-up messages to existing CoS broker workers via `cos-bridge`.
    Message {
        /// JSON request file accepted by `cos-bridge message`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
    },
    /// Inspect worker state for an `ownerId` via `cos-bridge`.
    Agents {
        /// JSON request file accepted by `cos-bridge agents`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
    },
    /// Collect unread worker reports for an `ownerId` via `cos-bridge`.
    Reports {
        /// JSON request file accepted by `cos-bridge reports`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
    },
    /// Acknowledge consumed worker report IDs via `cos-bridge`.
    Ack {
        /// JSON request file accepted by `cos-bridge ack`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
    },
    /// Inspect CoS outbox input delivery receipts via `cos-bridge`.
    Inputs {
        /// Optional JSON request file (`{"id": "..."}`) for `cos-bridge inputs`.
        #[arg(long, value_name = "FILE")]
        request_file: Option<PathBuf>,
    },
    /// List recorded CoS chat sessions via `cos-bridge`.
    Sessions {
        /// Optional JSON request file (`{"limit": ..., "cursor": ...}`) for `cos-bridge sessions`.
        #[arg(long, value_name = "FILE")]
        request_file: Option<PathBuf>,
    },
    /// Read live state for one CoS chat session via `cos-bridge`.
    Session {
        /// JSON request file (`{"sessionId": "..."}`) for `cos-bridge session`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
    },
    /// Stream or page events for one CoS chat session via `cos-bridge`.
    Updates {
        /// JSON request file (`{"sessionId": "...", ...}`) for `cos-bridge updates`.
        #[arg(long, value_name = "FILE")]
        request_file: PathBuf,
    },
}

/// Locate the executable `cos-bridge` binary on `PATH`, if installed.
pub fn bridge_path() -> Option<PathBuf> {
    env::var_os("PATH").and_then(|paths| {
        env::split_paths(&paths).find_map(|dir| {
            let candidate = dir.join("cos-bridge");
            fs::metadata(&candidate)
                .is_ok_and(|metadata| {
                    use std::os::unix::fs::PermissionsExt;
                    metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
                })
                .then_some(candidate)
        })
    })
}

fn missing_bridge_error() -> anyhow::Error {
    anyhow::anyhow!(
        "cos-bridge is not installed or executable on PATH. Install it explicitly from https://github.com/abdulsalamgs/cos-bridge; agent-delegate never installs dependencies automatically (run `agent-delegate cos preflight` for local checks, or `agent-delegate cos ask` for direct Local control API queries)"
    )
}

/// Dispatch an `agent-delegate cos` subcommand and return its process exit code.
pub fn run(args: &CosArgs, stdout: &mut dyn Write) -> Result<i32> {
    let data_dir = args.data_dir.as_deref();
    match &args.command {
        CosCommand::Acp(acp_args) => match &acp_args.action {
            None => {
                acp::serve_stdio(data_dir);
                Ok(0)
            }
            Some(CosAcpAction::T3Provider) => {
                let executable = env::current_exe().context("resolve this executable's path")?;
                let entry = acp::t3_provider_entry(&executable, data_dir);
                writeln!(stdout, "{}", serde_json::to_string_pretty(&entry)?)?;
                Ok(0)
            }
        },
        CosCommand::Preflight { scope, policy } => {
            let report = preflight::run_preflight(data_dir, &policy.to_selection(), *scope);
            writeln!(stdout, "{}", serde_json::to_string(&report)?)?;
            Ok(if report.ok { 0 } else { 1 })
        }
        CosCommand::Health {
            preflight: with_preflight,
            scope,
            policy,
        } => run_health_or_status(
            "health",
            *with_preflight,
            *scope,
            &policy.to_selection(),
            data_dir,
            stdout,
        ),
        CosCommand::Status {
            preflight: with_preflight,
            scope,
            policy,
        } => run_health_or_status(
            "status",
            *with_preflight,
            *scope,
            &policy.to_selection(),
            data_dir,
            stdout,
        ),
        CosCommand::Models => {
            let value = preflight::list_models_json(data_dir)?;
            writeln!(stdout, "{}", serde_json::to_string(&value)?)?;
            Ok(0)
        }
        CosCommand::Ask {
            prompt,
            prompt_file,
            policy,
            use_chatgpt_default,
            session_id,
            project_id,
            input_id,
            interrupt,
            timeout,
            delivery_timeout,
            no_wait,
            json,
        } => {
            let prompt_text = load_prompt(prompt.as_deref(), prompt_file.as_deref())?;
            let opts = AskOptions {
                prompt: prompt_text,
                selection: policy.to_selection(),
                use_chatgpt_default: *use_chatgpt_default,
                session_id: session_id.clone(),
                project_id: project_id.clone(),
                input_id: input_id.clone(),
                interrupt: *interrupt,
                timeout_secs: *timeout,
                delivery_timeout_secs: *delivery_timeout,
                no_wait: *no_wait,
                json: *json,
                data_dir: args.data_dir.clone(),
            };
            ask::run_ask(&opts, stdout)
        }
        CosCommand::Delegate {
            request_file,
            policy,
        } => forward_with_policy(
            "delegate",
            Some(request_file.as_path()),
            data_dir,
            &policy.to_selection(),
        ),
        CosCommand::Message { request_file } => {
            forward("message", Some(request_file.as_path()), data_dir)
        }
        CosCommand::Agents { request_file } => {
            forward("agents", Some(request_file.as_path()), data_dir)
        }
        CosCommand::Reports { request_file } => {
            forward("reports", Some(request_file.as_path()), data_dir)
        }
        CosCommand::Ack { request_file } => forward("ack", Some(request_file.as_path()), data_dir),
        CosCommand::Inputs { request_file } => forward("inputs", request_file.as_deref(), data_dir),
        CosCommand::Sessions { request_file } => {
            forward("sessions", request_file.as_deref(), data_dir)
        }
        CosCommand::Session { request_file } => {
            forward("session", Some(request_file.as_path()), data_dir)
        }
        CosCommand::Updates { request_file } => {
            forward("updates", Some(request_file.as_path()), data_dir)
        }
    }
}

fn load_prompt(inline: Option<&str>, file: Option<&Path>) -> Result<String> {
    if let Some(text) = inline {
        return Ok(text.to_owned());
    }
    let Some(path) = file else {
        bail!("either --prompt or --prompt-file is required");
    };
    if path == Path::new("-") {
        const MAX_STDIN_BYTES: usize = 256 * 1024;
        let mut bytes = Vec::new();
        let read = io::stdin()
            .take((MAX_STDIN_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .context("read prompt from stdin")?;
        if read > MAX_STDIN_BYTES {
            bail!("prompt on stdin exceeds {MAX_STDIN_BYTES} bytes");
        }
        return String::from_utf8(bytes).context("prompt on stdin is not valid UTF-8");
    }
    let bytes = http::read_bounded_file(path, 256 * 1024)
        .with_context(|| format!("cannot read prompt file {}", path.display()))?;
    String::from_utf8(bytes)
        .with_context(|| format!("prompt file {} is not valid UTF-8", path.display()))
}

fn run_health_or_status(
    action: &str,
    with_preflight: bool,
    scope: PreflightScope,
    selection: &ModelSelection,
    data_dir: Option<&Path>,
    stdout: &mut dyn Write,
) -> Result<i32> {
    if bridge_path().is_none() {
        if !with_preflight {
            return Err(missing_bridge_error());
        }
        let report = preflight::run_preflight(data_dir, selection, scope);
        let payload = serde_json::json!({
            "error": missing_bridge_error().to_string(),
            "local_preflight": report,
        });
        writeln!(stdout, "{}", serde_json::to_string(&payload)?)?;
        return Ok(if report.ok { 0 } else { 1 });
    }

    let mut command = Command::new("cos-bridge");
    command.arg(action).stdin(Stdio::null());
    if let Some(path) = data_dir {
        command.arg("--data-dir").arg(path);
    }
    let output = command.output().context("cannot execute cos-bridge")?;
    let code = output.status.code().unwrap_or(126);

    if !output.stderr.is_empty() {
        let _ = io::stderr().write_all(&output.stderr);
    }

    // Pure pass-through on success when --preflight is not requested.
    if code == 0 && !with_preflight {
        stdout.write_all(&output.stdout)?;
        return Ok(0);
    }

    let report = preflight::run_preflight(data_dir, selection, scope);
    let trimmed = std::str::from_utf8(&output.stdout)
        .ok()
        .map(str::trim)
        .unwrap_or("");
    if let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(trimmed) {
        map.insert("local_preflight".to_owned(), serde_json::to_value(&report)?);
        writeln!(stdout, "{}", serde_json::to_string(&Value::Object(map))?)?;
    } else if with_preflight {
        let payload = serde_json::json!({
            "bridge_stdout": trimmed,
            "bridge_exit_code": code,
            "local_preflight": report,
        });
        writeln!(stdout, "{}", serde_json::to_string(&payload)?)?;
    } else {
        stdout.write_all(&output.stdout)?;
    }

    if with_preflight {
        Ok(if code == 0 && report.ok {
            0
        } else if code != 0 {
            code
        } else {
            1
        })
    } else {
        Ok(code)
    }
}

/// Preserve cos-bridge's JSON-line output, error codes and at-most-once
/// delivery behavior using the default standard model policy for `delegate`.
pub fn forward(action: &str, request_file: Option<&Path>, data_dir: Option<&Path>) -> Result<i32> {
    forward_with_policy(action, request_file, data_dir, &ModelSelection::default())
}

/// Forward a worker/session command to `cos-bridge`, applying `selection` to
/// `delegate` before invoking the external CLI.
pub fn forward_with_policy(
    action: &str,
    request_file: Option<&Path>,
    data_dir: Option<&Path>,
    selection: &ModelSelection,
) -> Result<i32> {
    if bridge_path().is_none() {
        return Err(missing_bridge_error());
    }
    if action == "delegate" {
        let now_ms = policy::now_unix_ms()?;
        let dir = http::resolve_data_dir(data_dir)?;
        policy::check_worker_model_policy(&dir, now_ms, selection)?;
    }
    let mut command = Command::new("cos-bridge");
    command.arg(action).stdin(Stdio::null());
    if let Some(path) = request_file {
        command.arg("--request-file").arg(path);
    }
    if let Some(path) = data_dir {
        command.arg("--data-dir").arg(path);
    }
    let status = command.status().context("cannot execute cos-bridge")?;
    Ok(status.code().unwrap_or(126))
}

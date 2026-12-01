use anyhow::{bail, Context, Result};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::str::FromStr;

use crate::route::named;
use crate::Route;

/// A backend executable and its fully constructed child-process invocation.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Invocation {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub stdin: StdinSource,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum StdinSource {
    Null,
    Prompt(String),
    StreamPrompt(String),
}

pub(crate) fn uses_plain_prompt_stdin(program: &str) -> bool {
    matches!(program, "claude" | "pi" | OPENCODE_PROGRAM)
}

impl Invocation {
    fn from_stdin_prompt(
        program: impl Into<String>,
        args: Vec<String>,
        cwd: Option<PathBuf>,
        prompt: String,
    ) -> Result<Self> {
        let invocation = Self {
            program: program.into(),
            args,
            cwd,
            stdin: StdinSource::Prompt(prompt.clone()),
        };
        invocation.validate_prompt_channel(&prompt)?;
        Ok(invocation)
    }

    /// Check that `prompt` reaches this invocation through one channel only.
    ///
    /// Codex stdin prompts use a final `-`; Claude, Pi and OpenCode use `--`
    /// without a prompt argument. Argument prompts are final and have null
    /// child stdin.
    pub fn validate_prompt_channel(&self, prompt: &str) -> Result<()> {
        match (&self.stdin, self.args.last()) {
            (StdinSource::Prompt(actual), Some(marker))
                if actual == prompt
                    && ((self.program == "codex" && marker == "-")
                        || (uses_plain_prompt_stdin(&self.program) && marker == "--"))
                    && !self.args[..self.args.len() - 1]
                        .iter()
                        .any(|argument| argument == prompt) =>
            {
                Ok(())
            }
            (StdinSource::Null, Some(argument)) if argument == prompt => Ok(()),
            (StdinSource::StreamPrompt(actual), _) if actual == prompt => Ok(()),
            (StdinSource::StreamPrompt(_), _) => {
                bail!("stream prompt does not match the retained brief")
            }
            (StdinSource::Prompt(_), _) => {
                bail!("prompt must be supplied by stdin with no prompt argument")
            }
            (StdinSource::Null, _) => {
                bail!("prompt must be supplied by exactly one trailing argument")
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Backend {
    Codex,
    Claude,
    Pi,
    OpenCode,
    Antigravity,
}

impl Backend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Pi => "pi",
            Self::OpenCode => "opencode",
            Self::Antigravity => "antigravity",
        }
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Backend {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "codex" => Ok(Self::Codex),
            "claude" => Ok(Self::Claude),
            "pi" => Ok(Self::Pi),
            "opencode" => Ok(Self::OpenCode),
            "antigravity" => Ok(Self::Antigravity),
            _ => Err(format!(
                "unknown backend {value:?}; expected codex, claude, pi, opencode, or antigravity"
            )),
        }
    }
}

fn ensure_backend(route: &Route, expected: Backend) -> Result<()> {
    if route.backend == expected.as_str() {
        return Ok(());
    }
    bail!(
        "route is for backend {:?}, but the {} invocation builder was requested",
        route.backend,
        expected
    )
}

fn path_argument(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Resolve the Git common directory that a linked worktree needs to write.
///
/// The probe is deliberately best effort: a non-Git repository keeps the
/// existing invocation, while a successful result is canonical and validated
/// before it is exposed to Codex as an additional writable root.
fn linked_worktree_git_common_dir(repo: &Path) -> Option<PathBuf> {
    let canonical_repo = fs::canonicalize(repo).ok()?;
    if !canonical_repo.is_dir() {
        return None;
    }

    let output = Command::new("git")
        .arg("-C")
        .arg(&canonical_repo)
        .args([
            "rev-parse",
            "--is-inside-work-tree",
            "--show-toplevel",
            "--git-dir",
            "--git-common-dir",
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8(output.stdout).ok()?;
    let mut lines = stdout.lines();
    if lines.next()? != "true" {
        return None;
    }
    let worktree_root = canonical_git_path(&canonical_repo, lines.next()?)?;
    if !canonical_repo.starts_with(&worktree_root) {
        return None;
    }
    let git_dir = canonical_git_path(&canonical_repo, lines.next()?)?;
    let common_dir = canonical_git_path(&canonical_repo, lines.next()?)?;
    if lines.next().is_some()
        || git_dir == common_dir
        || !git_dir.is_dir()
        || !git_dir.starts_with(&common_dir)
        || !is_git_common_dir(&common_dir)
        || !linked_worktree_git_file_points_to(&worktree_root, &git_dir)
    {
        return None;
    }

    Some(common_dir)
}

fn is_git_common_dir(path: &Path) -> bool {
    path.join("HEAD").is_file() && path.join("config").is_file() && path.join("objects").is_dir()
}

fn canonical_git_path(repo: &Path, reported: &str) -> Option<PathBuf> {
    let reported = reported.trim();
    if reported.is_empty() {
        return None;
    }
    let reported = Path::new(reported);
    let path = if reported.is_absolute() {
        reported.to_path_buf()
    } else {
        repo.join(reported)
    };
    fs::canonicalize(path).ok()
}

fn linked_worktree_git_file_points_to(worktree_root: &Path, git_dir: &Path) -> bool {
    let Ok(contents) = fs::read_to_string(worktree_root.join(".git")) else {
        return false;
    };
    let Some(reported) = contents
        .lines()
        .find_map(|line| line.strip_prefix("gitdir:").map(str::trim))
    else {
        return false;
    };
    canonical_git_path(worktree_root, reported).as_deref() == Some(git_dir)
}

fn required_session_id(value: &str) -> Result<()> {
    if value.is_empty() || value.chars().any(char::is_whitespace) {
        bail!("session id must be non-empty and contain no whitespace")
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CodexSandbox {
    ReadOnly,
    WorkspaceWrite,
    DangerFullAccess,
    AutoReview,
}

impl CodexSandbox {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::WorkspaceWrite => "workspace-write",
            Self::AutoReview => "workspace-write",
            Self::DangerFullAccess => "danger-full-access",
        }
    }
}

/// Return whether a profile's work changes files. A write-shaped Claude or Pi
/// run omits the read-only instruction and requires an explicit repository.
pub fn profile_is_write_shaped(profile: &str) -> bool {
    matches!(profile, "implement" | "execute" | "computer-use")
}

/// Select whether a Claude or Pi run is read-only, honoring an explicit
/// override. The answer chooses the read-only instruction and the
/// explicit-repository requirement, never a permission mode or tool list.
pub fn sandbox_for_profile(profile: &str, explicit: Option<CodexSandbox>) -> CodexSandbox {
    explicit.unwrap_or_else(|| {
        if profile_is_write_shaped(profile) {
            CodexSandbox::WorkspaceWrite
        } else {
            CodexSandbox::ReadOnly
        }
    })
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CodexSession {
    Id(String),
    Last,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CodexMode {
    Fresh,
    Resume { session: CodexSession },
    Fork { session_id: String },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, clap::ValueEnum)]
pub enum CodexServiceTier {
    Default,
    #[value(alias = "fast")]
    Priority,
    Ultrafast,
}

impl CodexServiceTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Priority => "priority",
            Self::Ultrafast => "ultrafast",
        }
    }

    /// The per-run override in the retained Codex invocation.
    pub fn recorded(argv: &[String]) -> Option<Self> {
        argv.windows(2).find_map(|pair| {
            if pair[0] != "-c" {
                return None;
            }
            let value = pair[1].strip_prefix("service_tier=")?.trim_matches('"');
            <Self as clap::ValueEnum>::from_str(value, false).ok()
        })
    }
}

/// Build a Codex invocation with its required OS sandbox and stdin prompt.
pub fn build_codex_invocation(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: CodexMode,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Codex)?;
    let prompt = prompt.into();
    let mut args = vec!["exec".to_owned()];
    if sandbox == CodexSandbox::AutoReview {
        args.push("--approve-for-me".to_owned());
    } else {
        args.extend(["-s".to_owned(), sandbox.as_str().to_owned()]);
    }
    args.extend(["-C".to_owned(), path_argument(repo)]);

    args.push("--skip-git-repo-check".to_owned());

    if matches!(
        sandbox,
        CodexSandbox::WorkspaceWrite | CodexSandbox::AutoReview
    ) {
        if let Some(common_dir) = linked_worktree_git_common_dir(repo) {
            args.extend(["--add-dir".to_owned(), path_argument(&common_dir)]);
        }
    }

    if let Some(model) = named(&route.model) {
        args.extend(["-m".to_owned(), model.to_owned()]);
    }
    if let Some(effort) = named(&route.effort) {
        args.extend([
            "-c".to_owned(),
            format!("model_reasoning_effort=\"{effort}\""),
        ]);
    }

    match mode {
        CodexMode::Fresh => args.push("-".to_owned()),
        CodexMode::Resume { session } => {
            args.push("resume".to_owned());
            match session {
                CodexSession::Id(session_id) => {
                    required_session_id(&session_id)?;
                    args.push(session_id);
                }
                CodexSession::Last => args.push("--last".to_owned()),
            }
            args.push("-".to_owned());
        }
        CodexMode::Fork { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["fork".to_owned(), session_id, "-".to_owned()]);
        }
    }

    Invocation::from_stdin_prompt("codex", args, None, prompt)
}

/// Validate image references before retaining or launching a Codex exec round.
pub fn resolve_codex_images(
    backend: Backend,
    steerable: bool,
    files: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    if !files.is_empty() && (backend != Backend::Codex || steerable) {
        bail!("--attach requires the codex exec backend; omit --steerable");
    }
    files
        .iter()
        .map(|path| {
            let path = fs::canonicalize(path)
                .with_context(|| format!("resolve attachment {}", path.display()))?;
            if !path.is_file() {
                bail!("attachment must be a regular file: {}", path.display());
            }
            fs::File::open(&path).with_context(|| format!("read attachment {}", path.display()))?;
            let text = path.to_str().context("attachment path must be UTF-8")?;
            if text.contains(',') {
                bail!(
                    "attachment path cannot contain Codex's comma separator: {}",
                    path.display()
                );
            }
            Ok(path)
        })
        .collect()
}

/// Add per-prompt image flags after any exec resume or fork subcommand.
pub fn attach_codex_images(invocation: &mut Invocation, files: &[PathBuf]) {
    let position = invocation.args.len() - 1;
    invocation.args.splice(
        position..position,
        files
            .iter()
            .flat_map(|file| ["-i".to_owned(), path_argument(file)]),
    );
}

/// Read image paths retained in a Codex exec invocation.
pub fn codex_images(args: &[String]) -> Vec<PathBuf> {
    args.windows(2)
        .filter(|pair| pair[0] == "-i")
        .map(|pair| PathBuf::from(&pair[1]))
        .collect()
}

/// Read the sandbox declared by an exec or app-server invocation.
pub fn codex_sandbox(argv: &[String]) -> Option<CodexSandbox> {
    if argv.iter().any(|arg| arg == "--approve-for-me") {
        return Some(CodexSandbox::AutoReview);
    }
    let sandbox = argv.windows(2).find_map(|pair| {
        let value = if pair[0] == "-s" {
            pair[1].as_str()
        } else if pair[0] == "-c" {
            pair[1].strip_prefix("sandbox_mode=")?.trim_matches('"')
        } else {
            return None;
        };
        match value {
            "read-only" => Some(CodexSandbox::ReadOnly),
            "workspace-write" => Some(CodexSandbox::WorkspaceWrite),
            "danger-full-access" => Some(CodexSandbox::DangerFullAccess),
            _ => None,
        }
    });
    if sandbox == Some(CodexSandbox::WorkspaceWrite)
        && argv
            .windows(2)
            .any(|pair| pair[0] == "-c" && pair[1] == "approvals_reviewer=\"auto_review\"")
    {
        Some(CodexSandbox::AutoReview)
    } else {
        sandbox
    }
}

/// Construct a Codex stdio app-server with the same sandbox roots as exec.
pub fn build_codex_steerable_invocation(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: CodexMode,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    let prompt = prompt.into();
    let exec = build_codex_invocation(route, repo, sandbox, mode, prompt.clone())?;
    let mut args = vec![
        "app-server".into(),
        "-c".into(),
        format!("sandbox_mode=\"{}\"", sandbox.as_str()),
        "-c".into(),
        format!(
            "approval_policy=\"{}\"",
            if sandbox == CodexSandbox::AutoReview {
                "on-request"
            } else {
                "never"
            }
        ),
    ];
    if let Some(effort) = named(&route.effort) {
        args.extend(["-c".into(), format!("model_reasoning_effort=\"{effort}\"")]);
    }
    if sandbox == CodexSandbox::AutoReview {
        args.extend(["-c".into(), "approvals_reviewer=\"auto_review\"".into()]);
    }
    if let Some(root) = exec
        .args
        .windows(2)
        .find_map(|p| (p[0] == "--add-dir").then_some(&p[1]))
    {
        args.extend([
            "-c".into(),
            format!(
                "sandbox_workspace_write.writable_roots=[{}]",
                serde_json::to_string(root)?
            ),
        ]);
    }
    Ok(Invocation {
        program: "codex".into(),
        args,
        cwd: Some(repo.to_path_buf()),
        stdin: StdinSource::StreamPrompt(prompt),
    })
}

/// Extract a Codex session UUID from its human-readable header output.
pub fn extract_codex_session_id(output: &str) -> Option<String> {
    output.lines().find_map(|line| {
        let value = line.trim().strip_prefix("session id:")?.trim();
        is_session_id(value).then(|| value.to_owned())
    })
}

/// Extract the initialized Claude executor UUID from stream-json.
pub fn extract_claude_session_id(output: &str) -> Option<String> {
    output.lines().find_map(|line| {
        let record: serde_json::Value = serde_json::from_str(line).ok()?;
        if record["type"] != "system" || record["subtype"] != "init" {
            return None;
        }
        let value = record.get("session_id")?.as_str()?;
        is_session_id(value).then(|| value.to_owned())
    })
}

/// Extract the Antigravity conversation UUID from `agy --output-format stream-json`.
///
/// Prefers the `init` event's top-level `conversation_id`, falling back to a
/// terminal `result` event's `result.conversation_id` (or top-level
/// `conversation_id`).
pub fn extract_antigravity_session_id(output: &str) -> Option<String> {
    let mut from_result = None;
    for line in output.lines() {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        match record["event"].as_str() {
            Some("init") => {
                if let Some(id) = record
                    .get("conversation_id")
                    .and_then(serde_json::Value::as_str)
                    .filter(|id| is_session_id(id))
                {
                    return Some(id.to_owned());
                }
            }
            Some("result") if from_result.is_none() => {
                let candidate = record
                    .pointer("/result/conversation_id")
                    .or_else(|| record.get("conversation_id"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|id| is_session_id(id));
                if let Some(id) = candidate {
                    from_result = Some(id.to_owned());
                }
            }
            _ => {}
        }
    }
    from_result
}

fn is_session_id(value: &str) -> bool {
    if value.len() != 36 {
        return false;
    }
    value.bytes().enumerate().all(|(index, byte)| {
        if matches!(index, 8 | 13 | 18 | 23) {
            byte == b'-'
        } else {
            byte.is_ascii_hexdigit()
        }
    })
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ClaudeMode {
    Fresh,
    Resume { session_id: String },
    Fork { session_id: String },
}

/// Build a first-party Claude invocation with one prompt channel.
pub fn build_claude_invocation(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: ClaudeMode,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    build_claude_invocation_with_steering(route, repo, sandbox, mode, prompt, false)
}

/// System-prompt text every Claude run carries. The process exits when the
/// model ends its turn, so work parked on a background notification is
/// silently abandoned.
pub const CLAUDE_HEADLESS_INSTRUCTION: &str = "This session is non-interactive and ends when your turn ends; no notification or background task will resume it. Bash defaults to a 30-minute foreground timeout and accepts an explicit timeout up to 7200000 ms (2 hours). Size each command's timeout for the full gate, including any build-slot wait. Run every command in the foreground, and never end a turn while waiting on background work.";

/// Foreground Bash budgets pinned by each Claude launch.
#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ClaudeBashTimeouts {
    pub default_ms: u64,
    pub max_ms: u64,
}

impl Default for ClaudeBashTimeouts {
    fn default() -> Self {
        Self {
            default_ms: 30 * 60 * 1000,
            max_ms: 2 * 60 * 60 * 1000,
        }
    }
}

impl ClaudeBashTimeouts {
    fn settings(self) -> String {
        serde_json::json!({"env": {
            "BASH_DEFAULT_TIMEOUT_MS": self.default_ms.to_string(),
            "BASH_MAX_TIMEOUT_MS": self.max_ms.to_string(),
        }})
        .to_string()
    }
}

/// System-prompt text a read-only run carries. Read-only is this sentence and
/// nothing more: the run keeps full access, so it can still write the records
/// its work owes.
pub const READ_ONLY_INSTRUCTION: &str = "This run is read-only: change no repository or configuration file. Journal entries (`arc journal ...`), your own scratch directory, your report and the output of builds and tests you run are always fine to write.";

/// Whether a recorded invocation appends the read-only instruction.
pub fn instructs_read_only(argv: &[String]) -> bool {
    argv.windows(2)
        .any(|pair| pair[0] == "--append-system-prompt" && pair[1].contains(READ_ONLY_INSTRUCTION))
}

pub fn build_claude_invocation_with_steering(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: ClaudeMode,
    prompt: impl Into<String>,
    steerable: bool,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Claude)?;
    let prompt = prompt.into();
    // Every run uses the one permission mode that never asks; read-only is a
    // sentence in the appended system prompt, not a mode.
    let system_prompt = match sandbox {
        CodexSandbox::ReadOnly => format!("{CLAUDE_HEADLESS_INSTRUCTION} {READ_ONLY_INSTRUCTION}"),
        CodexSandbox::WorkspaceWrite => CLAUDE_HEADLESS_INSTRUCTION.to_owned(),
        CodexSandbox::DangerFullAccess => bail!("danger-full-access is a Codex-specific mode"),
        CodexSandbox::AutoReview => bail!("approve-for-me is a Codex-specific mode"),
    };
    let mut args = vec!["-p".to_owned()];
    for (flag, value) in [("--model", &route.model), ("--effort", &route.effort)] {
        if let Some(value) = named(value) {
            args.extend([flag.to_owned(), value.to_owned()]);
        }
    }
    args.extend([
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--verbose".to_owned(),
        "--disable-slash-commands".to_owned(),
        "--no-chrome".to_owned(),
        "--disallowedTools".to_owned(),
        "Agent".to_owned(),
        "--permission-mode".to_owned(),
        "bypassPermissions".to_owned(),
        "--append-system-prompt".to_owned(),
        system_prompt,
        "--settings".to_owned(),
        ClaudeBashTimeouts::default().settings(),
    ]);

    match mode {
        ClaudeMode::Fresh => {}
        ClaudeMode::Resume { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["--resume".to_owned(), session_id]);
        }
        ClaudeMode::Fork { session_id } => {
            required_session_id(&session_id)?;
            args.extend([
                "--resume".to_owned(),
                session_id,
                "--fork-session".to_owned(),
            ]);
        }
    }
    if steerable {
        args.extend(["--input-format".to_owned(), "stream-json".to_owned()]);
        Ok(Invocation {
            program: "claude".into(),
            args,
            cwd: Some(repo.to_path_buf()),
            stdin: StdinSource::StreamPrompt(prompt),
        })
    } else {
        args.push("--".to_owned());
        Invocation::from_stdin_prompt("claude", args, Some(repo.to_path_buf()), prompt)
    }
}

/// Whether a Pi run carries the read-only instruction. Both modes keep Pi's
/// default tools and full user access.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PiMode {
    ReadOnly,
    Write,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PiContext {
    Default,
    CleanRoom,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct PiOperationOptions {
    pub mode: PiMode,
    pub context: PiContext,
}

impl PiOperationOptions {
    pub const fn read_only() -> Self {
        Self {
            mode: PiMode::ReadOnly,
            context: PiContext::Default,
        }
    }

    pub const fn write() -> Self {
        Self {
            mode: PiMode::Write,
            context: PiContext::Default,
        }
    }

    pub const fn read_only_clean_room() -> Self {
        Self {
            mode: PiMode::ReadOnly,
            context: PiContext::CleanRoom,
        }
    }

    pub const fn write_clean_room() -> Self {
        Self {
            mode: PiMode::Write,
            context: PiContext::CleanRoom,
        }
    }

    pub fn for_profile(
        profile: &str,
        explicit_sandbox: Option<CodexSandbox>,
        clean_room: bool,
    ) -> Self {
        let mode = match sandbox_for_profile(profile, explicit_sandbox) {
            CodexSandbox::ReadOnly => PiMode::ReadOnly,
            CodexSandbox::WorkspaceWrite
            | CodexSandbox::DangerFullAccess
            | CodexSandbox::AutoReview => PiMode::Write,
        };
        let context = if clean_room {
            PiContext::CleanRoom
        } else {
            PiContext::Default
        };
        Self { mode, context }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum PiOperation {
    Fresh { session_id: String },
    Resume { session_id: String },
    Fork { session_id: String },
}

/// Build a Pi invocation. The caller must select both access and context mode.
pub fn build_pi_invocation(
    route: &Route,
    repo: &Path,
    options: PiOperationOptions,
    operation: PiOperation,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    build_pi_invocation_with_steering(route, repo, options, operation, prompt, false)
}

pub fn build_pi_invocation_with_steering(
    route: &Route,
    repo: &Path,
    options: PiOperationOptions,
    operation: PiOperation,
    prompt: impl Into<String>,
    steerable: bool,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Pi)?;
    let prompt = prompt.into();
    let mut args = Vec::new();
    for (flag, value) in [
        ("--provider", &route.provider),
        ("--model", &route.model),
        ("--thinking", &route.effort),
    ] {
        if let Some(value) = named(value) {
            args.extend([flag.to_owned(), value.to_owned()]);
        }
    }
    if steerable {
        args.extend(["--mode".to_owned(), "rpc".to_owned()]);
    } else {
        args.insert(0, "-p".to_owned());
    }

    match operation {
        PiOperation::Fresh { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["--session-id".to_owned(), session_id]);
        }
        PiOperation::Resume { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["--session".to_owned(), session_id]);
        }
        PiOperation::Fork { session_id } => {
            required_session_id(&session_id)?;
            if !steerable {
                args.extend(["--mode".to_owned(), "json".to_owned()]);
            }
            args.extend(["--fork".to_owned(), session_id]);
        }
    }

    // Keep extensions loaded for agent-status reporting, but prevent an
    // executor from delegating onward. A brief can say it, but a brief is not
    // a mechanism.
    args.extend(["--exclude-tools".to_owned(), "subagent".to_owned()]);
    if options.mode == PiMode::ReadOnly {
        args.extend([
            "--append-system-prompt".to_owned(),
            READ_ONLY_INSTRUCTION.to_owned(),
        ]);
    }
    if options.context == PiContext::CleanRoom {
        args.extend([
            "--no-extensions".to_owned(),
            "--no-skills".to_owned(),
            "--no-context-files".to_owned(),
        ]);
    }
    if steerable {
        Ok(Invocation {
            program: "pi".into(),
            args,
            cwd: Some(repo.to_path_buf()),
            stdin: StdinSource::StreamPrompt(prompt),
        })
    } else {
        args.push("--".to_owned());
        Invocation::from_stdin_prompt("pi", args, Some(repo.to_path_buf()), prompt)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum OpenCodeMode {
    Fresh,
    Resume { session_id: String },
    Fork { session_id: String },
}

pub const OPENCODE_PROGRAM: &str = "opencode2";

const OPENCODE_DEFAULT_EFFORT: &str = "default";

/// Build an OpenCode v2 invocation with the repository as its child cwd.
pub fn build_opencode_invocation(
    route: &Route,
    repo: &Path,
    mode: OpenCodeMode,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    ensure_backend(route, Backend::OpenCode)?;
    if named(&route.effort).is_some_and(|effort| effort != OPENCODE_DEFAULT_EFFORT) {
        bail!(
            "refused: {OPENCODE_PROGRAM} run cannot honor model {:?} at requested effort {:?}: OpenCode cannot honor any effort currently resolved by agent-routing because provider {:?} declares no variants",
            route.model,
            route.effort,
            route.provider
        )
    }
    let mut args = vec!["run".to_owned()];
    match (named(&route.provider), named(&route.model)) {
        (Some(provider), Some(model)) => {
            args.extend(["-m".to_owned(), format!("{provider}/{model}")]);
        }
        (None, Some(model)) => args.extend(["-m".to_owned(), model.to_owned()]),
        (Some(provider), None) => bail!(
            "refused: {OPENCODE_PROGRAM} run names provider {provider:?} only as part of a model; name --model as well"
        ),
        (None, None) => {}
    }

    match mode {
        OpenCodeMode::Fresh => {}
        OpenCodeMode::Resume { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["--session".to_owned(), session_id]);
        }
        OpenCodeMode::Fork { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["--session".to_owned(), session_id, "--fork".to_owned()]);
        }
    }
    // `opencode2 run` joins its message arguments, quoting each one that holds
    // a space, so only stdin delivers the prompt's bytes as written.
    args.push("--".to_owned());
    Invocation::from_stdin_prompt(
        OPENCODE_PROGRAM,
        args,
        Some(repo.to_path_buf()),
        prompt.into(),
    )
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum AntigravityMode {
    Fresh,
    Resume { session_id: String },
    Fork { session_id: String },
}

pub const ANTIGRAVITY_PROGRAM: &str = "agy";

/// Whether a recorded Antigravity argv carries the read-only instruction
/// (one-shot `-p <prompt>`) or a legacy `--mode plan` flag.
pub fn antigravity_is_read_only(argv: &[String]) -> bool {
    argv.windows(2).any(|pair| {
        (pair[0] == "-p" && pair[1].contains(READ_ONLY_INSTRUCTION))
            || (pair[0] == "--mode" && pair[1] == "plan")
    })
}

/// Append the read-only instruction for read-only Antigravity runs while
/// preserving any opening `tapes-parent:` marker line at the start of `prompt`.
pub fn antigravity_prompt_for_sandbox(prompt: &str, sandbox: CodexSandbox) -> String {
    if sandbox == CodexSandbox::ReadOnly && !prompt.contains(READ_ONLY_INSTRUCTION) {
        format!("{prompt}\n\n{READ_ONLY_INSTRUCTION}")
    } else {
        prompt.to_owned()
    }
}

/// Build an official Google Antigravity (`agy`) headless invocation.
pub fn build_antigravity_invocation(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: AntigravityMode,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    build_antigravity_invocation_with_steering(route, repo, sandbox, mode, prompt, false)
}

/// Build an official Google Antigravity (`agy`) invocation in one-shot print
/// mode (`-p`) or streaming JSON input mode (`--input-format stream-json`).
pub fn build_antigravity_invocation_with_steering(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: AntigravityMode,
    prompt: impl Into<String>,
    steerable: bool,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Antigravity)?;
    match sandbox {
        CodexSandbox::ReadOnly | CodexSandbox::WorkspaceWrite => {}
        CodexSandbox::DangerFullAccess => bail!("danger-full-access is a Codex-specific mode"),
        CodexSandbox::AutoReview => bail!("approve-for-me is a Codex-specific mode"),
    }
    let prompt = prompt.into();
    let mut args = Vec::new();
    if steerable {
        args.extend(["--input-format".to_owned(), "stream-json".to_owned()]);
    }
    // Every headless `agy` run passes `--disable-slash-commands` and
    // `--dangerously-skip-permissions`: headless `agy` auto-denies shell
    // commands without it, and read-only is carried as an instruction in the
    // prompt (matching Claude and Pi) rather than a permission mode.
    args.extend([
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--disable-slash-commands".to_owned(),
    ]);
    for (flag, value) in [("--model", &route.model), ("--effort", &route.effort)] {
        if let Some(value) = named(value) {
            args.extend([flag.to_owned(), value.to_owned()]);
        }
    }
    args.push("--dangerously-skip-permissions".to_owned());
    match mode {
        AntigravityMode::Fresh => {}
        AntigravityMode::Resume { session_id } => {
            required_session_id(&session_id)?;
            args.extend(["--conversation".to_owned(), session_id]);
        }
        AntigravityMode::Fork { .. } => {
            bail!("antigravity headless CLI does not support forking a conversation");
        }
    }
    let effective_prompt = antigravity_prompt_for_sandbox(&prompt, sandbox);
    let invocation = if steerable {
        Invocation {
            program: ANTIGRAVITY_PROGRAM.into(),
            args,
            cwd: Some(repo.to_path_buf()),
            stdin: StdinSource::StreamPrompt(effective_prompt.clone()),
        }
    } else {
        // `agy -p` requires the prompt as the flag's argument; streaming mode
        // must omit `-p` because `agy` drops `-p` under `--input-format stream-json`.
        args.extend(["-p".to_owned(), effective_prompt.clone()]);
        Invocation {
            program: ANTIGRAVITY_PROGRAM.into(),
            args,
            cwd: Some(repo.to_path_buf()),
            stdin: StdinSource::Null,
        }
    };
    invocation.validate_prompt_channel(&effective_prompt)?;
    Ok(invocation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    use crate::route::{parse_route, route_command_args, RouteRequest};

    fn route(backend: &str) -> Route {
        Route {
            validated: Default::default(),
            author: None,
            review: None,
            selection_kind: crate::SelectionKind::Resolved,
            backend: backend.to_owned(),
            effort: "high".to_owned(),
            model: "example-model-1".to_owned(),
            profile: "implement".to_owned(),
            provider: "openai-codex".to_owned(),
            route_version: "5bf2abc9a675".to_owned(),
            stability: "stable".to_owned(),
            cross_pool: None,
            operator_named: false,
            unrouted: None,
            base_profile: None,
            canonical_model: None,
            backend_model: None,
            reason: None,
            direction: None,
            baseline: None,
        }
    }

    fn unrouted(backend: &str, model: Option<&str>, effort: Option<&str>) -> Route {
        crate::route::unrouted_route(
            crate::route::UnroutedRequest {
                profile: "implement".into(),
                backend: backend.into(),
                model: model.map(str::to_owned),
                effort: effort.map(str::to_owned),
                provider: (backend == "pi").then(|| "fixture-provider".to_owned()),
                ..Default::default()
            },
            crate::route::UnroutedCause::Absent,
        )
        .unwrap()
    }

    /// An unrouted run hands the backend exactly the values its caller
    /// named and leaves out the rest, so the backend's own default runs. A
    /// builder that wrote an empty `--model` would ask the backend for a
    /// model named "".
    #[test]
    fn an_unrouted_invocation_passes_only_the_named_values() {
        let repo = Path::new("/tmp");
        let named = unrouted("claude", Some("fixture-model"), Some("high"));
        let claude = build_claude_invocation(
            &named,
            repo,
            CodexSandbox::WorkspaceWrite,
            ClaudeMode::Fresh,
            "x",
        )
        .unwrap();
        assert!(claude
            .args
            .windows(2)
            .any(|pair| pair == ["--model", "fixture-model"]));
        assert!(claude
            .args
            .windows(2)
            .any(|pair| pair == ["--effort", "high"]));
        let bare = unrouted("claude", None, None);
        let claude = build_claude_invocation(
            &bare,
            repo,
            CodexSandbox::WorkspaceWrite,
            ClaudeMode::Fresh,
            "x",
        )
        .unwrap();
        assert!(!claude
            .args
            .iter()
            .any(|arg| arg == "--model" || arg == "--effort" || arg.is_empty()));

        let codex = build_codex_invocation(
            &unrouted("codex", None, Some("low")),
            repo,
            CodexSandbox::ReadOnly,
            CodexMode::Fresh,
            "x",
        )
        .unwrap();
        assert!(!codex.args.contains(&"-m".to_owned()), "{:?}", codex.args);
        assert!(codex
            .args
            .contains(&"model_reasoning_effort=\"low\"".to_owned()));

        let pi = build_pi_invocation(
            &unrouted("pi", Some("fixture-model"), None),
            repo,
            PiOperationOptions::read_only(),
            PiOperation::Fresh {
                session_id: "fixture-session".into(),
            },
            "x",
        )
        .unwrap();
        assert!(pi
            .args
            .windows(2)
            .any(|pair| pair == ["--model", "fixture-model"]));
        assert!(pi
            .args
            .windows(2)
            .any(|pair| pair == ["--provider", "fixture-provider"]));
        assert!(!pi.args.contains(&"--thinking".to_owned()), "{:?}", pi.args);

        let opencode = build_opencode_invocation(
            &unrouted("opencode", None, None),
            repo,
            OpenCodeMode::Fresh,
            "x",
        )
        .unwrap();
        assert!(
            !opencode.args.contains(&"-m".to_owned()),
            "{:?}",
            opencode.args
        );
    }

    fn assert_prompt(invocation: &Invocation, prompt: &str) {
        invocation.validate_prompt_channel(prompt).unwrap();
    }

    #[test]
    fn route_parser_reads_the_resolver_shape() {
        let raw = r#"{"backend":"codex","effort":"low","model":"example-model-1","profile":"extract","provider":"openai-codex","route_version":"5bf2abc9a675","stability":"stable"}"#;
        let parsed = parse_route(raw).unwrap();

        assert_eq!(parsed.backend, "codex");
        assert_eq!(parsed.effort, "low");
        assert_eq!(parsed.model, "example-model-1");
        assert_eq!(parsed.profile, "extract");
        assert_eq!(parsed.provider, "openai-codex");
        assert_eq!(parsed.route_version, "5bf2abc9a675");
        assert_eq!(parsed.stability, "stable");
    }

    #[test]
    fn route_command_args_keep_optional_policy_flags_explicit() {
        let mut request = RouteRequest::new("extract", "opencode");
        assert_eq!(
            route_command_args(&request),
            ["resolve", "extract", "--backend", "opencode", "--json"]
        );

        request.variant = Some("opencode-go".to_owned());
        request.allow_experimental = true;
        assert_eq!(
            route_command_args(&request),
            [
                "resolve",
                "extract",
                "--backend",
                "opencode",
                "--variant",
                "opencode-go",
                "--allow-experimental",
                "--json"
            ]
        );
    }

    #[test]
    fn invocation_validator_rejects_both_or_neither_prompt_channels() {
        let both = Invocation {
            program: "pi".to_owned(),
            args: vec!["brief".to_owned()],
            cwd: None,
            stdin: StdinSource::Prompt("brief".to_owned()),
        };
        assert!(both.validate_prompt_channel("brief").is_err());

        let neither = Invocation {
            program: "pi".to_owned(),
            args: Vec::new(),
            cwd: None,
            stdin: StdinSource::Null,
        };
        assert!(neither.validate_prompt_channel("brief").is_err());
    }

    #[test]
    fn reviewer_configuration_does_not_widen_a_recorded_sandbox() {
        let argv = vec![
            "app-server".into(),
            "-c".into(),
            "approvals_reviewer=\"auto_review\"".into(),
        ];
        assert_eq!(codex_sandbox(&argv), None);
        for sandbox in [CodexSandbox::ReadOnly, CodexSandbox::DangerFullAccess] {
            let mut configured = argv.clone();
            configured.extend([
                "-c".into(),
                format!("sandbox_mode=\"{}\"", sandbox.as_str()),
            ]);
            assert_eq!(codex_sandbox(&configured), Some(sandbox));
        }
    }

    #[test]
    fn codex_auto_review_survives_exec_and_app_server_follow_ups() {
        for mode in [
            CodexMode::Fresh,
            CodexMode::Resume {
                session: CodexSession::Id("parent".into()),
            },
            CodexMode::Fork {
                session_id: "parent".into(),
            },
        ] {
            let invocation = build_codex_invocation(
                &route("codex"),
                Path::new("/task"),
                CodexSandbox::AutoReview,
                mode.clone(),
                "brief",
            )
            .unwrap();
            assert!(invocation.args.contains(&"--approve-for-me".into()));
            assert!(!invocation.args.contains(&"-s".into()));
            assert!(invocation.args.contains(&"--skip-git-repo-check".into()));
            assert!(!invocation
                .args
                .contains(&"--dangerously-bypass-approvals-and-sandbox".into()));
            assert_eq!(
                codex_sandbox(&invocation.args),
                Some(CodexSandbox::AutoReview)
            );
            let server = build_codex_steerable_invocation(
                &route("codex"),
                Path::new("/task"),
                CodexSandbox::AutoReview,
                mode,
                "brief",
            )
            .unwrap();
            assert!(server
                .args
                .contains(&"sandbox_mode=\"workspace-write\"".into()));
            assert!(server
                .args
                .contains(&"approval_policy=\"on-request\"".into()));
            assert!(server
                .args
                .contains(&"approvals_reviewer=\"auto_review\"".into()));
            assert!(!server.args.contains(&"approval_policy=\"never\"".into()));
            assert_eq!(codex_sandbox(&server.args), Some(CodexSandbox::AutoReview));
        }
    }

    #[test]
    fn codex_skips_the_git_repo_check_in_every_sandbox() {
        for mode in [
            CodexMode::Fresh,
            CodexMode::Resume {
                session: CodexSession::Id("session-1".to_owned()),
            },
            CodexMode::Fork {
                session_id: "session-2".to_owned(),
            },
        ] {
            for sandbox in [
                CodexSandbox::ReadOnly,
                CodexSandbox::WorkspaceWrite,
                CodexSandbox::DangerFullAccess,
            ] {
                let invocation = build_codex_invocation(
                    &route("codex"),
                    Path::new("/task"),
                    sandbox,
                    mode.clone(),
                    "test",
                )
                .unwrap();
                assert!(invocation
                    .args
                    .windows(2)
                    .any(|p| p == ["-s", sandbox.as_str()]));
                assert!(invocation.args.iter().any(|p| p == "--skip-git-repo-check"));
            }
        }
        let workspace = build_codex_invocation(
            &route("codex"),
            Path::new("/task"),
            CodexSandbox::WorkspaceWrite,
            CodexMode::Fresh,
            "test",
        )
        .unwrap();
        assert!(workspace.args.iter().any(|p| p == "--skip-git-repo-check"));
    }

    #[test]
    fn codex_fresh_emits_each_required_sandbox_and_reads_stdin() {
        for (sandbox, expected, skip) in [
            (CodexSandbox::ReadOnly, "read-only", true),
            (CodexSandbox::WorkspaceWrite, "workspace-write", true),
        ] {
            let invocation = build_codex_invocation(
                &route("codex"),
                Path::new("/repo"),
                sandbox,
                CodexMode::Fresh,
                "brief",
            )
            .unwrap();

            assert_eq!(invocation.program, "codex");
            assert_eq!(invocation.cwd, None);
            assert_eq!(invocation.args[0..3], ["exec", "-s", expected]);
            let mut expected_args = vec!["exec", "-s", expected, "-C", "/repo"];
            if skip {
                expected_args.push("--skip-git-repo-check");
            }
            expected_args.extend([
                "-m",
                "example-model-1",
                "-c",
                "model_reasoning_effort=\"high\"",
                "-",
            ]);
            assert_eq!(invocation.args, expected_args);
            assert_prompt(&invocation, "brief");
            assert_eq!(invocation.stdin, StdinSource::Prompt("brief".to_owned()));
        }
    }

    #[test]
    fn codex_exec_keeps_its_result_in_the_recording() {
        let invocation = build_codex_invocation(
            &route("codex"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            CodexMode::Fresh,
            "brief",
        )
        .unwrap();

        assert_eq!(
            invocation.args,
            [
                "exec",
                "-s",
                "read-only",
                "-C",
                "/repo",
                "--skip-git-repo-check",
                "-m",
                "example-model-1",
                "-c",
                "model_reasoning_effort=\"high\"",
                "-"
            ]
        );
        assert_prompt(&invocation, "brief");
    }

    #[test]
    fn codex_resume_and_fork_put_global_flags_before_subcommands() {
        let resume = build_codex_invocation(
            &route("codex"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            CodexMode::Resume {
                session: CodexSession::Id("session-123".to_owned()),
            },
            "follow-up",
        )
        .unwrap();
        let sandbox_position = resume.args.iter().position(|arg| arg == "-s").unwrap();
        let resume_position = resume.args.iter().position(|arg| arg == "resume").unwrap();
        assert!(resume_position > sandbox_position);
        assert_eq!(resume.args.last(), Some(&"-".to_owned()));
        assert!(resume
            .args
            .windows(2)
            .any(|pair| pair == ["resume", "session-123"]));
        assert_prompt(&resume, "follow-up");

        let last = build_codex_invocation(
            &route("codex"),
            Path::new("/repo"),
            CodexSandbox::WorkspaceWrite,
            CodexMode::Resume {
                session: CodexSession::Last,
            },
            "last follow-up",
        )
        .unwrap();
        assert!(last
            .args
            .windows(2)
            .any(|pair| pair == ["resume", "--last"]));
        assert_prompt(&last, "last follow-up");

        let fork = build_codex_invocation(
            &route("codex"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            CodexMode::Fork {
                session_id: "session-456".to_owned(),
            },
            "fork brief",
        )
        .unwrap();
        assert!(fork
            .args
            .windows(2)
            .any(|pair| pair == ["fork", "session-456"]));
        assert_prompt(&fork, "fork brief");
    }

    #[test]
    fn codex_app_server_keeps_access_effort_and_prompt_channel() {
        for sandbox in [
            CodexSandbox::ReadOnly,
            CodexSandbox::WorkspaceWrite,
            CodexSandbox::DangerFullAccess,
        ] {
            let invocation = build_codex_steerable_invocation(
                &route("codex"),
                Path::new("/workspace"),
                sandbox,
                CodexMode::Fresh,
                "brief",
            )
            .unwrap();
            assert_eq!(invocation.args[0], "app-server");
            assert_eq!(codex_sandbox(&invocation.args), Some(sandbox));
            assert_eq!(invocation.cwd.as_deref(), Some(Path::new("/workspace")));
            assert!(invocation
                .args
                .windows(2)
                .any(|p| p == ["-c", "approval_policy=\"never\""]));
            assert!(invocation.args.windows(2).any(|p| p[0] == "-c"
                && p[1] == format!("model_reasoning_effort=\"{}\"", route("codex").effort)));
            invocation.validate_prompt_channel("brief").unwrap();
            assert!(!invocation.args.iter().any(|a| a == "brief" || a == "exec"));
        }
    }

    #[test]
    fn codex_session_id_extraction_handles_header_and_missing_id() {
        let header =
            "OpenAI Codex\nversion: 1\nsession id: 00000000-0000-7000-8000-000000000001\nworking\n";
        assert_eq!(
            extract_codex_session_id(header),
            Some("00000000-0000-7000-8000-000000000001".to_owned())
        );
        assert_eq!(extract_codex_session_id("OpenAI Codex\nworking\n"), None);
    }

    #[test]
    fn claude_fresh_runs_every_access_without_asking_and_keeps_one_prompt() {
        for sandbox in [CodexSandbox::ReadOnly, CodexSandbox::WorkspaceWrite] {
            let invocation = build_claude_invocation(
                &route("claude"),
                Path::new("/repo"),
                sandbox,
                ClaudeMode::Fresh,
                "brief",
            )
            .unwrap();

            assert_eq!(invocation.program, "claude");
            assert_eq!(invocation.cwd, Some(Path::new("/repo").to_path_buf()));
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--permission-mode", "bypassPermissions"]));
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--model", "example-model-1"]));
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--effort", "high"]));
            assert!(invocation
                .args
                .iter()
                .any(|argument| argument == "--disable-slash-commands"));
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--disallowedTools", "Agent"]));
            let settings = invocation
                .args
                .windows(2)
                .find(|pair| pair[0] == "--settings")
                .unwrap();
            let settings: serde_json::Value = serde_json::from_str(&settings[1]).unwrap();
            assert_eq!(settings["env"]["BASH_DEFAULT_TIMEOUT_MS"], "1800000");
            assert_eq!(settings["env"]["BASH_MAX_TIMEOUT_MS"], "7200000");
            assert_eq!(invocation.stdin, StdinSource::Prompt("brief".into()));
            assert_prompt(&invocation, "brief");
        }
    }

    #[test]
    fn markdown_briefs_use_stdin_without_becoming_options() {
        let brief = "- Fix the parser";

        let claude = build_claude_invocation(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            brief,
        )
        .unwrap();
        let pi = build_pi_invocation(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::read_only(),
            PiOperation::Fresh {
                session_id: "fixed-session-id".to_owned(),
            },
            brief,
        )
        .unwrap();

        for invocation in [claude, pi] {
            assert_eq!(invocation.args.last().map(String::as_str), Some("--"));
            assert!(!invocation.args.iter().any(|arg| arg == brief));
            assert_eq!(invocation.stdin, StdinSource::Prompt(brief.into()));
            assert_prompt(&invocation, brief);
        }
    }

    #[test]
    fn claude_resume_and_fork_use_native_session_flags() {
        let resume = build_claude_invocation(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Resume {
                session_id: "session-123".to_owned(),
            },
            "resume brief",
        )
        .unwrap();
        assert!(resume
            .args
            .windows(2)
            .any(|pair| pair == ["--resume", "session-123"]));
        assert!(!resume
            .args
            .iter()
            .any(|argument| argument == "--fork-session"));

        let fork = build_claude_invocation(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::WorkspaceWrite,
            ClaudeMode::Fork {
                session_id: "session-123".to_owned(),
            },
            "fork brief",
        )
        .unwrap();
        assert!(fork
            .args
            .windows(2)
            .any(|pair| pair == ["--resume", "session-123"]));
        assert!(fork
            .args
            .iter()
            .any(|argument| argument == "--fork-session"));
        assert_prompt(&resume, "resume brief");
        assert_prompt(&fork, "fork brief");
    }

    #[test]
    fn claude_session_id_comes_only_from_stream_json_init() {
        let id = "00000000-0000-4000-8000-000000000001";
        let output =
            format!("noise session_id: {id}\n{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{id}\"}}\n");
        assert_eq!(extract_claude_session_id(&output), Some(id.to_owned()));
        assert_eq!(
            extract_claude_session_id(&format!("session_id: {id}")),
            None
        );
        assert_eq!(
            extract_claude_session_id(&format!(
                "{{\"type\":\"result\",\"is_error\":true,\"session_id\":\"{id}\"}}"
            )),
            None
        );
        assert_eq!(
            extract_claude_session_id("{\"type\":\"result\",\"session_id\":\"bad\"}"),
            None
        );
    }

    #[test]
    fn claude_init_identity_is_not_replaced_by_an_echoed_parent() {
        let parent = "00000000-0000-4000-8000-000000000001";
        let child = "00000000-0000-4000-8000-000000000002";
        let output = format!("{{\"type\":\"result\",\"is_error\":true,\"session_id\":\"{parent}\"}}\n{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{child}\"}}\n{{\"type\":\"result\",\"session_id\":\"{parent}\"}}\n");
        assert_eq!(extract_claude_session_id(&output), Some(child.into()));
    }

    #[test]
    fn no_pi_profile_passes_tools_and_read_only_profiles_carry_the_instruction() {
        let operations = [
            PiOperation::Fresh {
                session_id: "profile-session".to_owned(),
            },
            PiOperation::Resume {
                session_id: "resume-session".to_owned(),
            },
            PiOperation::Fork {
                session_id: "fork-session".to_owned(),
            },
        ];
        for profile in PROFILES {
            for operation in &operations {
                for steerable in [false, true] {
                    let invocation = build_pi_invocation_with_steering(
                        &route("pi"),
                        Path::new("/repo"),
                        PiOperationOptions::for_profile(profile, None, false),
                        operation.clone(),
                        "profile brief",
                        steerable,
                    )
                    .unwrap();
                    assert!(
                        !invocation.args.iter().any(|argument| argument == "--tools"),
                        "{profile}"
                    );
                    assert!(invocation
                        .args
                        .windows(2)
                        .any(|pair| pair == ["--exclude-tools", "subagent"]));
                    assert_eq!(
                        invocation
                            .args
                            .windows(2)
                            .any(|pair| pair == ["--append-system-prompt", READ_ONLY_INSTRUCTION]),
                        !profile_is_write_shaped(profile),
                        "unexpected instruction for profile {profile}"
                    );
                    assert_eq!(
                        instructs_read_only(&invocation.args),
                        !profile_is_write_shaped(profile)
                    );
                }
            }
        }

        for (explicit_sandbox, read_only) in [
            (CodexSandbox::ReadOnly, true),
            (CodexSandbox::WorkspaceWrite, false),
        ] {
            for profile in PROFILES {
                let invocation = build_pi_invocation(
                    &route("pi"),
                    Path::new("/repo"),
                    PiOperationOptions::for_profile(profile, Some(explicit_sandbox), false),
                    PiOperation::Fresh {
                        session_id: "override-session".to_owned(),
                    },
                    "override brief",
                )
                .unwrap();
                assert!(!invocation.args.iter().any(|argument| argument == "--tools"));
                assert_eq!(
                    instructs_read_only(&invocation.args),
                    read_only,
                    "sandbox override did not win for profile {profile}"
                );
            }
        }
    }

    #[test]
    fn pi_excludes_subagent_for_every_operation_without_disabling_extensions() {
        let operations = [
            PiOperation::Fresh {
                session_id: "fresh-session".to_owned(),
            },
            PiOperation::Resume {
                session_id: "resume-session".to_owned(),
            },
            PiOperation::Fork {
                session_id: "fork-session".to_owned(),
            },
        ];

        for operation in operations {
            let invocation = build_pi_invocation(
                &route("pi"),
                Path::new("/repo"),
                PiOperationOptions::write(),
                operation,
                "brief",
            )
            .unwrap();
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--exclude-tools", "subagent"]));
            assert!(!invocation
                .args
                .iter()
                .any(|argument| argument == "--no-extensions"));
        }
    }

    #[test]
    fn pi_fresh_read_only_is_provider_explicit_and_not_clean_room_by_default() {
        let invocation = build_pi_invocation(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::read_only(),
            PiOperation::Fresh {
                session_id: "fixed-session-id".to_owned(),
            },
            "brief",
        )
        .unwrap();

        assert_eq!(invocation.program, "pi");
        assert_eq!(invocation.cwd, Some(Path::new("/repo").to_path_buf()));
        assert_eq!(
            invocation.args,
            [
                "-p",
                "--provider",
                "openai-codex",
                "--model",
                "example-model-1",
                "--thinking",
                "high",
                "--session-id",
                "fixed-session-id",
                "--exclude-tools",
                "subagent",
                "--append-system-prompt",
                READ_ONLY_INSTRUCTION,
                "--"
            ]
        );
        assert!(!invocation.args.iter().any(|arg| arg == "--no-extensions"));
        assert!(!invocation.args.iter().any(|arg| arg == "--no-skills"));
        assert!(!invocation
            .args
            .iter()
            .any(|arg| arg == "--no-context-files"));
        assert_eq!(invocation.stdin, StdinSource::Prompt("brief".into()));
        assert_prompt(&invocation, "brief");
    }

    #[test]
    fn pi_write_mode_is_explicit_and_clean_room_is_opt_in() {
        let write = build_pi_invocation(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::write(),
            PiOperation::Fresh {
                session_id: "write-session".to_owned(),
            },
            "write brief",
        )
        .unwrap();
        assert!(!write.args.iter().any(|arg| arg == "--tools"));
        assert!(!instructs_read_only(&write.args));
        assert!(write
            .args
            .windows(2)
            .any(|pair| pair == ["--exclude-tools", "subagent"]));
        assert!(!write.args.iter().any(|arg| arg == "--no-extensions"));
        assert_prompt(&write, "write brief");

        let clean = build_pi_invocation(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::read_only_clean_room(),
            PiOperation::Fresh {
                session_id: "clean-session".to_owned(),
            },
            "clean brief",
        )
        .unwrap();
        assert!(!clean.args.iter().any(|arg| arg == "--tools"));
        assert!(clean
            .args
            .windows(2)
            .any(|pair| pair == ["--append-system-prompt", READ_ONLY_INSTRUCTION]));
        assert!(clean
            .args
            .windows(2)
            .any(|pair| pair == ["--exclude-tools", "subagent"]));
        for flag in ["--no-extensions", "--no-skills", "--no-context-files"] {
            assert!(clean.args.iter().any(|arg| arg == flag));
        }
        assert_prompt(&clean, "clean brief");
    }

    #[test]
    fn pi_forks_emit_the_child_header_without_pin_to_the_parent() {
        let invocation = build_pi_invocation(
            &route("pi"),
            Path::new("/task"),
            PiOperationOptions::read_only(),
            PiOperation::Fork {
                session_id: "parent-session".into(),
            },
            "brief",
        )
        .unwrap();
        assert!(invocation
            .args
            .windows(2)
            .any(|pair| pair == ["--mode", "json"]));
        assert!(invocation
            .args
            .windows(2)
            .any(|pair| pair == ["--fork", "parent-session"]));
        assert!(!invocation.args.contains(&"--session-id".into()));
    }

    #[test]
    fn pi_resume_and_fork_keep_provider_and_cwd_for_each_operation() {
        let operations = [
            (
                PiOperation::Resume {
                    session_id: "resume-session".to_owned(),
                },
                ["--session", "resume-session"],
            ),
            (
                PiOperation::Fork {
                    session_id: "fork-session".to_owned(),
                },
                ["--fork", "fork-session"],
            ),
        ];

        for (operation, marker) in operations {
            let invocation = build_pi_invocation(
                &route("pi"),
                Path::new("/repo"),
                PiOperationOptions::read_only(),
                operation,
                "follow-up",
            )
            .unwrap();
            assert!(invocation.args.windows(2).any(|pair| pair == marker));
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--provider", "openai-codex"]));
            assert!(invocation
                .args
                .windows(2)
                .any(|pair| pair == ["--exclude-tools", "subagent"]));
            assert_eq!(invocation.cwd, Some(Path::new("/repo").to_path_buf()));
            assert_prompt(&invocation, "follow-up");
        }
    }

    #[test]
    fn opencode_fresh_uses_repository_cwd_and_stdin_prompt_without_variant() {
        let invocation = build_opencode_invocation(
            &opencode_route("default"),
            Path::new("/repo"),
            OpenCodeMode::Fresh,
            "brief",
        )
        .unwrap();

        assert_eq!(invocation.program, "opencode2");
        assert_eq!(invocation.cwd, Some(Path::new("/repo").to_path_buf()));
        assert_eq!(
            invocation.args,
            ["run", "-m", "opencode-go/fixture-model", "--"]
        );
        assert_eq!(invocation.stdin, StdinSource::Prompt("brief".into()));
        assert_prompt(&invocation, "brief");
    }

    #[test]
    fn opencode_resume_and_fork_use_the_documented_session_flags() {
        let resume = build_opencode_invocation(
            &opencode_route("default"),
            Path::new("/repo"),
            OpenCodeMode::Resume {
                session_id: "resume-session".to_owned(),
            },
            "resume brief",
        )
        .unwrap();
        assert!(resume
            .args
            .windows(2)
            .any(|pair| pair == ["--session", "resume-session"]));
        assert_prompt(&resume, "resume brief");

        let fork = build_opencode_invocation(
            &opencode_route("default"),
            Path::new("/repo"),
            OpenCodeMode::Fork {
                session_id: "fork-session".to_owned(),
            },
            "fork brief",
        )
        .unwrap();
        assert!(fork
            .args
            .windows(3)
            .any(|window| window == ["--session", "fork-session", "--fork"]));
        assert_prompt(&fork, "fork brief");
    }

    #[test]
    fn opencode_preserves_flag_like_prompts_in_every_mode() {
        for brief in ["- Fix the parser", "---\ntitle: Task\n---", "--help", "--"] {
            for mode in [
                OpenCodeMode::Fresh,
                OpenCodeMode::Resume {
                    session_id: "resume-session".into(),
                },
                OpenCodeMode::Fork {
                    session_id: "fork-session".into(),
                },
            ] {
                let invocation = build_opencode_invocation(
                    &opencode_route("default"),
                    Path::new("/repo"),
                    mode,
                    brief,
                )
                .unwrap();
                assert_eq!(invocation.args.last().map(String::as_str), Some("--"));
                assert_eq!(invocation.stdin, StdinSource::Prompt(brief.into()));
                invocation.validate_prompt_channel(brief).unwrap();
            }
        }
    }

    #[test]
    fn opencode_prompts_use_stdin_at_every_size_in_every_mode() {
        for prompt in [
            "x".repeat(64 * 1024),
            "é".repeat(64 * 1024),
            "a prompt with spaces".to_owned(),
        ] {
            for mode in [
                OpenCodeMode::Fresh,
                OpenCodeMode::Resume {
                    session_id: "fixture".into(),
                },
                OpenCodeMode::Fork {
                    session_id: "fixture".into(),
                },
            ] {
                let invocation = build_opencode_invocation(
                    &opencode_route("default"),
                    Path::new("/repo"),
                    mode,
                    &prompt,
                )
                .unwrap();
                invocation.validate_prompt_channel(&prompt).unwrap();
                assert_eq!(invocation.stdin, StdinSource::Prompt(prompt.clone()));
                assert!(!invocation.args.contains(&prompt));
            }
        }
    }

    #[test]
    fn opencode_refuses_currently_resolved_efforts_before_building_invocation() {
        for effort in ["low", "max"] {
            let error = build_opencode_invocation(
                &opencode_route(effort),
                Path::new("/repo"),
                OpenCodeMode::Fresh,
                "brief",
            )
            .unwrap_err();

            assert_eq!(
                error.to_string(),
                format!(
                    "refused: opencode2 run cannot honor model \"fixture-model\" at requested effort {effort:?}: OpenCode cannot honor any effort currently resolved by agent-routing because provider \"opencode-go\" declares no variants"
                )
            );
        }
    }

    /// The model name is a fixture rather than a roster id: these tests
    /// assert how a resolved route becomes an invocation, and naming a real
    /// route here would pin one.
    fn opencode_route(effort: &str) -> Route {
        Route {
            validated: crate::route::Validated,
            author: None,
            review: None,
            selection_kind: crate::SelectionKind::Resolved,
            backend: "opencode".to_owned(),
            effort: effort.to_owned(),
            model: "fixture-model".to_owned(),
            profile: "extract:opencode-go".to_owned(),
            provider: "opencode-go".to_owned(),
            route_version: "fixture".to_owned(),
            stability: "experimental".to_owned(),
            cross_pool: None,
            operator_named: false,
            unrouted: None,
            base_profile: None,
            canonical_model: None,
            backend_model: None,
            reason: None,
            direction: None,
            baseline: None,
        }
    }

    #[test]
    fn streamed_input_is_opt_in_for_claude_and_pi() {
        let claude = build_claude_invocation(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            "brief",
        )
        .unwrap();
        let claude_default = build_claude_invocation_with_steering(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            "brief",
            false,
        )
        .unwrap();
        assert_eq!(claude, claude_default);
        assert_eq!(claude.args.last(), Some(&"--".into()));
        assert_eq!(claude.stdin, StdinSource::Prompt("brief".into()));
        let claude_stream = build_claude_invocation_with_steering(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            "brief",
            true,
        )
        .unwrap();
        assert!(claude_stream
            .args
            .windows(2)
            .any(|part| part == ["--input-format", "stream-json"]));
        assert_eq!(
            claude_stream.stdin,
            StdinSource::StreamPrompt("brief".into())
        );
        assert!(!claude_stream.args.contains(&"brief".into()));

        let operation = PiOperation::Fresh {
            session_id: "session".into(),
        };
        let pi = build_pi_invocation(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::read_only(),
            operation.clone(),
            "brief",
        )
        .unwrap();
        let pi_default = build_pi_invocation_with_steering(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::read_only(),
            operation.clone(),
            "brief",
            false,
        )
        .unwrap();
        assert_eq!(pi, pi_default);
        assert_eq!(pi.args.first(), Some(&"-p".into()));
        let pi_stream = build_pi_invocation_with_steering(
            &route("pi"),
            Path::new("/repo"),
            PiOperationOptions::read_only(),
            operation,
            "brief",
            true,
        )
        .unwrap();
        assert!(pi_stream
            .args
            .windows(2)
            .any(|part| part == ["--mode", "rpc"]));
        assert_eq!(pi_stream.stdin, StdinSource::StreamPrompt("brief".into()));
        assert!(!pi_stream.args.contains(&"-p".into()));
    }

    #[test]
    fn claude_runs_carry_the_headless_instruction_in_every_mode() {
        for (mode, steerable) in [
            (ClaudeMode::Fresh, false),
            (
                ClaudeMode::Resume {
                    session_id: "session".into(),
                },
                false,
            ),
            (
                ClaudeMode::Fork {
                    session_id: "session".into(),
                },
                false,
            ),
            (ClaudeMode::Fresh, true),
        ] {
            let invocation = build_claude_invocation_with_steering(
                &route("claude"),
                Path::new("/repo"),
                CodexSandbox::ReadOnly,
                mode.clone(),
                "brief",
                steerable,
            )
            .unwrap();
            let flag = invocation
                .args
                .iter()
                .position(|arg| arg == "--append-system-prompt")
                .unwrap_or_else(|| panic!("{mode:?} lacks --append-system-prompt"));
            assert!(invocation.args[flag + 1].starts_with(CLAUDE_HEADLESS_INSTRUCTION));
            assert_eq!(
                invocation
                    .args
                    .iter()
                    .filter(|arg| *arg == "--append-system-prompt")
                    .count(),
                1
            );
            if !steerable {
                assert_eq!(invocation.args.last().map(String::as_str), Some("--"));
                let end = invocation.args.iter().position(|arg| arg == "--").unwrap();
                assert!(flag + 1 < end);
                assert_prompt(&invocation, "brief");
            }
        }
    }

    /// The appended system prompt a Claude invocation carries.
    fn claude_system_prompt(invocation: &Invocation) -> &str {
        let flag = invocation
            .args
            .iter()
            .position(|arg| arg == "--append-system-prompt")
            .expect("--append-system-prompt");
        &invocation.args[flag + 1]
    }

    const PROFILES: [&str; 9] = [
        "implement",
        "execute",
        "computer-use",
        "extract",
        "explore",
        "plan",
        "review",
        "design",
        "generate",
    ];

    #[test]
    fn no_claude_profile_is_fenced_and_read_only_profiles_are_told_so() {
        let modes = [
            ClaudeMode::Fresh,
            ClaudeMode::Resume {
                session_id: "session".into(),
            },
            ClaudeMode::Fork {
                session_id: "session".into(),
            },
        ];
        for profile in PROFILES {
            for mode in &modes {
                for steerable in [false, true] {
                    let invocation = build_claude_invocation_with_steering(
                        &route("claude"),
                        Path::new("/repo"),
                        sandbox_for_profile(profile, None),
                        mode.clone(),
                        "brief",
                        steerable,
                    )
                    .unwrap();
                    let options = &invocation.args[..invocation
                        .args
                        .iter()
                        .position(|arg| arg == "--")
                        .unwrap_or(invocation.args.len())];
                    assert!(!options.iter().any(|arg| arg == "plan"), "{profile}");
                    assert!(
                        !options.iter().any(|arg| arg.starts_with("--tools")),
                        "{profile}"
                    );
                    assert!(options
                        .windows(2)
                        .any(|pair| pair == ["--permission-mode", "bypassPermissions"]));
                    let expected = if profile_is_write_shaped(profile) {
                        CLAUDE_HEADLESS_INSTRUCTION.to_owned()
                    } else {
                        format!("{CLAUDE_HEADLESS_INSTRUCTION} {READ_ONLY_INSTRUCTION}")
                    };
                    assert_eq!(claude_system_prompt(&invocation), expected, "{profile}");
                    assert_eq!(
                        instructs_read_only(&invocation.args),
                        !profile_is_write_shaped(profile),
                        "{profile}"
                    );
                }
            }
        }
    }

    #[test]
    fn an_explicit_read_only_override_on_claude_selects_the_instruction() {
        let invocation = build_claude_invocation(
            &route("claude"),
            Path::new("/repo"),
            sandbox_for_profile("implement", Some(CodexSandbox::ReadOnly)),
            ClaudeMode::Fresh,
            "brief",
        )
        .unwrap();
        assert!(invocation
            .args
            .windows(2)
            .any(|pair| pair == ["--permission-mode", "bypassPermissions"]));
        assert!(claude_system_prompt(&invocation).ends_with(READ_ONLY_INSTRUCTION));
        assert!(instructs_read_only(&invocation.args));
    }

    #[test]
    fn the_read_only_instruction_keeps_records_writable() {
        for writable in [
            "arc journal",
            "scratch directory",
            "report",
            "builds and tests",
        ] {
            assert!(READ_ONLY_INSTRUCTION.contains(writable), "{writable}");
        }
        assert!(READ_ONLY_INSTRUCTION.contains("change no repository or configuration file"));
    }
    #[test]
    fn claude_and_pi_prompts_use_stdin_for_every_size_and_operation() {
        for prompt in [
            "- brief\n秘密".to_owned(),
            format!("---\n{}", "界".repeat(48_000)),
        ] {
            for mode in [
                ClaudeMode::Fresh,
                ClaudeMode::Resume {
                    session_id: "fixture-session".into(),
                },
                ClaudeMode::Fork {
                    session_id: "fixture-session".into(),
                },
            ] {
                let invocation = build_claude_invocation(
                    &route("claude"),
                    Path::new("/fixtures/project"),
                    CodexSandbox::WorkspaceWrite,
                    mode,
                    &prompt,
                )
                .unwrap();
                invocation.validate_prompt_channel(&prompt).unwrap();
                assert!(
                    matches!(&invocation.stdin, StdinSource::Prompt(actual) if actual == &prompt)
                );
                assert!(!invocation.args.contains(&prompt));
            }
            for operation in [
                PiOperation::Fresh {
                    session_id: "fixture-session".into(),
                },
                PiOperation::Resume {
                    session_id: "fixture-session".into(),
                },
                PiOperation::Fork {
                    session_id: "fixture-session".into(),
                },
            ] {
                let invocation = build_pi_invocation(
                    &route("pi"),
                    Path::new("/fixtures/project"),
                    PiOperationOptions::read_only(),
                    operation,
                    &prompt,
                )
                .unwrap();
                invocation.validate_prompt_channel(&prompt).unwrap();
                assert!(
                    matches!(&invocation.stdin, StdinSource::Prompt(actual) if actual == &prompt)
                );
                assert!(!invocation.args.contains(&prompt));
            }
        }
    }

    #[test]
    fn antigravity_backend_parses_and_builds_one_shot_and_steerable_invocations() {
        assert_eq!(
            Backend::from_str("antigravity").unwrap(),
            Backend::Antigravity
        );
        assert_eq!(Backend::Antigravity.as_str(), "antigravity");

        let repo = Path::new("/fixtures/project");
        let agy_route = route("antigravity");

        // Write one-shot invocation
        let write = build_antigravity_invocation(
            &agy_route,
            repo,
            CodexSandbox::WorkspaceWrite,
            AntigravityMode::Fresh,
            "implement feature",
        )
        .unwrap();
        assert_eq!(write.program, ANTIGRAVITY_PROGRAM);
        assert_eq!(write.cwd.as_deref(), Some(repo));
        assert_eq!(write.stdin, StdinSource::Null);
        assert_eq!(
            write.args,
            [
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--model",
                "example-model-1",
                "--effort",
                "high",
                "--dangerously-skip-permissions",
                "-p",
                "implement feature",
            ]
        );
        assert!(!antigravity_is_read_only(&write.args));

        // Read-only one-shot invocation preserves opening tapes-parent marker line
        let marked_prompt = "tapes-parent: codex:parent-session\nreview this patch";
        let read_only = build_antigravity_invocation(
            &agy_route,
            repo,
            CodexSandbox::ReadOnly,
            AntigravityMode::Fresh,
            marked_prompt,
        )
        .unwrap();
        assert!(antigravity_is_read_only(&read_only.args));
        assert!(read_only
            .args
            .iter()
            .any(|arg| arg == "--dangerously-skip-permissions"));
        assert!(read_only
            .args
            .iter()
            .any(|arg| arg == "--disable-slash-commands"));
        let delivered = read_only.args.last().unwrap();
        assert!(delivered.starts_with("tapes-parent: codex:parent-session\n"));
        assert!(delivered.contains(READ_ONLY_INSTRUCTION));

        // Resume invocation
        let resumed = build_antigravity_invocation(
            &agy_route,
            repo,
            CodexSandbox::WorkspaceWrite,
            AntigravityMode::Resume {
                session_id: "4f7bfda6-e078-4c60-8b0d-15f76a97dc27".into(),
            },
            "follow up",
        )
        .unwrap();
        assert!(resumed
            .args
            .windows(2)
            .any(|pair| pair == ["--conversation", "4f7bfda6-e078-4c60-8b0d-15f76a97dc27"]));

        // Steerable invocation omits -p and uses StreamPrompt
        let steerable = build_antigravity_invocation_with_steering(
            &agy_route,
            repo,
            CodexSandbox::WorkspaceWrite,
            AntigravityMode::Fresh,
            "steerable brief",
            true,
        )
        .unwrap();
        assert!(steerable
            .args
            .windows(2)
            .any(|pair| pair == ["--input-format", "stream-json"]));
        assert!(steerable
            .args
            .windows(2)
            .any(|pair| pair == ["--output-format", "stream-json"]));
        assert!(!steerable.args.iter().any(|arg| arg == "-p"));
        assert_eq!(
            steerable.stdin,
            StdinSource::StreamPrompt("steerable brief".into())
        );

        // Unrouted omits --model and --effort
        let unrouted_inv = build_antigravity_invocation(
            &unrouted("antigravity", None, None),
            repo,
            CodexSandbox::WorkspaceWrite,
            AntigravityMode::Fresh,
            "brief",
        )
        .unwrap();
        assert!(!unrouted_inv.args.iter().any(|arg| arg == "--model"));
        assert!(!unrouted_inv.args.iter().any(|arg| arg == "--effort"));

        // Fork and Codex-only sandboxes are refused
        let fork_err = build_antigravity_invocation(
            &agy_route,
            repo,
            CodexSandbox::WorkspaceWrite,
            AntigravityMode::Fork {
                session_id: "4f7bfda6-e078-4c60-8b0d-15f76a97dc27".into(),
            },
            "fork",
        )
        .unwrap_err();
        assert!(fork_err.to_string().contains("fork"));
        assert!(build_antigravity_invocation(
            &agy_route,
            repo,
            CodexSandbox::DangerFullAccess,
            AntigravityMode::Fresh,
            "brief",
        )
        .is_err());
        assert!(build_antigravity_invocation(
            &agy_route,
            repo,
            CodexSandbox::AutoReview,
            AntigravityMode::Fresh,
            "brief",
        )
        .is_err());
    }

    #[test]
    fn extract_antigravity_session_id_reads_init_and_result_events() {
        let init_id = "c3b66b04-872b-4fbe-a3a4-058a026ef20a";
        let result_id = "4f7bfda6-e078-4c60-8b0d-15f76a97dc27";
        let stream = format!(
            concat!(
                "{{\"event\":\"init\",\"conversation_id\":\"{init}\",\"init\":{{\"cwd\":\"/tmp\"}}}}\n",
                "{{\"event\":\"step_update\",\"step_update\":{{\"conversation_id\":\"{init}\",\"step_index\":0,\"state\":\"DONE\",\"step_type\":\"user_input\"}}}}\n",
                "{{\"event\":\"result\",\"result\":{{\"conversation_id\":\"{res}\",\"status\":\"SUCCESS\",\"response\":\"OK\"}}}}\n"
            ),
            init = init_id,
            res = result_id,
        );
        assert_eq!(
            extract_antigravity_session_id(&stream),
            Some(init_id.to_owned())
        );

        let result_only = format!(
            "{{\"event\":\"result\",\"result\":{{\"conversation_id\":\"{result_id}\",\"status\":\"SUCCESS\",\"response\":\"OK\"}}}}\n"
        );
        assert_eq!(
            extract_antigravity_session_id(&result_only),
            Some(result_id.to_owned())
        );

        let empty_error =
            r#"{"event":"result","result":{"conversation_id":"","status":"ERROR","error":"bad"}}"#;
        assert_eq!(extract_antigravity_session_id(empty_error), None);
        assert_eq!(
            extract_antigravity_session_id(
                "not json\nconversation_id: c3b66b04-872b-4fbe-a3a4-058a026ef20a"
            ),
            None
        );
    }
}

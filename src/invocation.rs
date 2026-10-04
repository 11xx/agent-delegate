use anyhow::{bail, Result};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::str::FromStr;
use std::sync::OnceLock;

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

    fn from_argument_prompt(
        program: impl Into<String>,
        args: Vec<String>,
        cwd: Option<PathBuf>,
        prompt: String,
    ) -> Result<Self> {
        let invocation = Self {
            program: program.into(),
            args,
            cwd,
            stdin: StdinSource::Null,
        };
        invocation.validate_prompt_channel(&prompt)?;
        Ok(invocation)
    }

    /// Check that `prompt` reaches this invocation through one channel only.
    ///
    /// A stdin prompt uses the final `-` marker accepted by Codex. An argument
    /// prompt must be the final argument and must use a null child stdin.
    pub fn validate_prompt_channel(&self, prompt: &str) -> Result<()> {
        match (&self.stdin, self.args.last()) {
            (StdinSource::Prompt(actual), Some(marker))
                if actual == prompt
                    && marker == "-"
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
}

impl Backend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Pi => "pi",
            Self::OpenCode => "opencode",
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
            _ => Err(format!(
                "unknown backend {value:?}; expected codex, claude, pi, or opencode"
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
}

impl CodexSandbox {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::WorkspaceWrite => "workspace-write",
            Self::DangerFullAccess => "danger-full-access",
        }
    }
}

/// Return whether a profile requires action-capable backend tools.
pub fn profile_is_write_shaped(profile: &str) -> bool {
    matches!(profile, "implement" | "execute" | "computer-use")
}

/// Select the Pi access mode, honoring an explicit sandbox override.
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

/// Build a Codex invocation with its required OS sandbox and stdin prompt.
pub fn build_codex_invocation(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: CodexMode,
    report_path: Option<&Path>,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Codex)?;
    let prompt = prompt.into();
    let mut args = vec![
        "exec".to_owned(),
        "-s".to_owned(),
        sandbox.as_str().to_owned(),
        "-C".to_owned(),
        path_argument(repo),
    ];

    // Codex's trust check guards write access to the task directory. Full
    // access is unfenced user access and a read-only run cannot write there,
    // so neither is fenced by the check and neither needs a Git repository.
    if sandbox != CodexSandbox::WorkspaceWrite {
        args.push("--skip-git-repo-check".to_owned());
    }

    if sandbox == CodexSandbox::WorkspaceWrite {
        if let Some(common_dir) = linked_worktree_git_common_dir(repo) {
            args.extend(["--add-dir".to_owned(), path_argument(&common_dir)]);
        }
    }

    args.extend([
        "-m".to_owned(),
        route.model.clone(),
        "-c".to_owned(),
        format!("model_reasoning_effort=\"{}\"", route.effort),
    ]);

    if let Some(report_path) = report_path {
        args.extend(["-o".to_owned(), path_argument(report_path)]);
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

/// Read the sandbox declared by an exec or app-server invocation.
pub fn codex_sandbox(argv: &[String]) -> Option<CodexSandbox> {
    argv.windows(2).find_map(|pair| {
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
    })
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
    let exec = build_codex_invocation(route, repo, sandbox, mode, None, prompt.clone())?;
    let mut args = vec![
        "app-server".into(),
        "-c".into(),
        format!("sandbox_mode=\"{}\"", sandbox.as_str()),
        "-c".into(),
        "approval_policy=\"never\"".into(),
        "-c".into(),
        format!("model_reasoning_effort=\"{}\"", route.effort),
    ];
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

/// Extract the native Claude session UUID from a stream-json record.
pub fn extract_claude_session_id(output: &str) -> Option<String> {
    output.lines().find_map(|line| {
        let record: serde_json::Value = serde_json::from_str(line).ok()?;
        let value = record.get("session_id")?.as_str()?;
        is_session_id(value).then(|| value.to_owned())
    })
}

/// Extract Claude's final assistant text from its terminal stream-json record.
pub fn extract_claude_result(output: &str) -> Option<String> {
    output.lines().rev().find_map(|line| {
        let record: serde_json::Value = serde_json::from_str(line).ok()?;
        (record.get("type")?.as_str()? == "result")
            .then(|| record.get("result")?.as_str().map(str::to_owned))?
    })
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

/// Build a first-party Claude invocation with one argument prompt.
pub fn build_claude_invocation(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: ClaudeMode,
    prompt: impl Into<String>,
) -> Result<Invocation> {
    build_claude_invocation_with_steering(route, repo, sandbox, mode, prompt, false, None)
}

/// Canonical tool names an exact `--tools` allowlist may contain, each with
/// its Claude built-in equivalent. A name without one is refused for Claude;
/// Pi accepts every canonical name. Parsing, the refusal, `--help` and the
/// guide all read this table.
const TOOLS: [(&str, Option<&str>); 7] = [
    ("read", Some("Read")),
    ("grep", Some("Grep")),
    ("find", Some("Glob")),
    ("ls", None),
    ("bash", Some("Bash")),
    ("edit", Some("Edit")),
    ("write", Some("Write")),
];

/// The canonical tool names Pi accepts in an allowlist.
pub fn pi_tool_names() -> Vec<&'static str> {
    TOOLS.iter().map(|(name, _)| *name).collect()
}

/// The canonical tool names Claude accepts in an allowlist.
pub fn claude_tool_names() -> Vec<&'static str> {
    TOOLS
        .iter()
        .filter(|(_, claude)| claude.is_some())
        .map(|(name, _)| *name)
        .collect()
}

/// Which canonical names each backend accepts, as `--tools` values.
pub fn tools_help() -> &'static str {
    static HELP: OnceLock<String> = OnceLock::new();
    HELP.get_or_init(|| {
        format!(
            "Exact tool allowlist, comma-separated canonical names. Pi accepts {}; Claude accepts {}",
            pi_tool_names().join(","),
            claude_tool_names().join(",")
        )
    })
}

/// Parse a comma-separated allowlist of canonical tool names.
pub fn parse_tools(list: &str) -> Result<Vec<String>> {
    let mut tools: Vec<String> = Vec::new();
    for name in list.split(',').map(str::trim) {
        if !TOOLS.iter().any(|(canonical, _)| *canonical == name) {
            bail!(
                "unknown tool {name:?}; allowed tools: {}",
                pi_tool_names().join(", ")
            );
        }
        if tools.iter().any(|tool| tool == name) {
            bail!("duplicate tool {name:?}");
        }
        tools.push(name.to_owned());
    }
    Ok(tools)
}

fn claude_tool_name(tool: &str) -> Result<&'static str> {
    match TOOLS.iter().find(|(name, _)| *name == tool) {
        Some((_, Some(claude))) => Ok(claude),
        _ => bail!(
            "Claude cannot preserve tool restriction {tool}; Claude accepts {}",
            claude_tool_names().join(",")
        ),
    }
}

/// Map canonical tool names onto Claude's built-in tool names.
pub fn claude_tools(tools: &[String]) -> Result<Vec<&'static str>> {
    tools.iter().map(|tool| claude_tool_name(tool)).collect()
}

/// System-prompt text every Claude run carries. The process exits when the
/// model ends its turn, so work parked on a background notification is
/// silently abandoned.
pub const CLAUDE_HEADLESS_INSTRUCTION: &str = "This session is non-interactive and ends when your turn ends; no notification or background task will resume it. Run every command in the foreground with a generous timeout, and never end a turn while waiting on background work.";

pub fn build_claude_invocation_with_steering(
    route: &Route,
    repo: &Path,
    sandbox: CodexSandbox,
    mode: ClaudeMode,
    prompt: impl Into<String>,
    steerable: bool,
    tools: Option<&[String]>,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Claude)?;
    let tools = tools.map(claude_tools).transpose()?;
    let prompt = prompt.into();
    let permission_mode = match sandbox {
        CodexSandbox::ReadOnly => "plan",
        CodexSandbox::WorkspaceWrite => "bypassPermissions",
        CodexSandbox::DangerFullAccess => bail!("danger-full-access is a Codex-specific mode"),
    };
    let mut args = vec![
        "-p".to_owned(),
        "--model".to_owned(),
        route.model.clone(),
        "--effort".to_owned(),
        route.effort.clone(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--verbose".to_owned(),
        "--disable-slash-commands".to_owned(),
        "--no-chrome".to_owned(),
        "--disallowedTools".to_owned(),
        "Agent".to_owned(),
        "--permission-mode".to_owned(),
        permission_mode.to_owned(),
        "--append-system-prompt".to_owned(),
        CLAUDE_HEADLESS_INSTRUCTION.to_owned(),
    ];
    // Claude's `--tools` is variadic: a separate value would swallow every
    // following argument, the prompt included.
    if let Some(tools) = tools {
        args.push(format!("--tools={}", tools.join(",")));
    }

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
    // A brief is Markdown, and Markdown routinely opens with `- ` or a `---`
    // frontmatter fence. Without the end-of-options marker the parser reads
    // that first line as a flag and the run dies before the model sees it.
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
        args.push(prompt.clone());
        Invocation::from_argument_prompt("claude", args, Some(repo.to_path_buf()), prompt)
    }
}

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
            CodexSandbox::WorkspaceWrite | CodexSandbox::DangerFullAccess => PiMode::Write,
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
    build_pi_invocation_with_steering(route, repo, options, operation, prompt, false, None)
}

pub fn build_pi_invocation_with_steering(
    route: &Route,
    repo: &Path,
    options: PiOperationOptions,
    operation: PiOperation,
    prompt: impl Into<String>,
    steerable: bool,
    tools: Option<&[String]>,
) -> Result<Invocation> {
    ensure_backend(route, Backend::Pi)?;
    let prompt = prompt.into();
    let mut args = vec![
        "--provider".to_owned(),
        route.provider.clone(),
        "--model".to_owned(),
        route.model.clone(),
        "--thinking".to_owned(),
        route.effort.clone(),
    ];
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
            args.extend(["--fork".to_owned(), session_id]);
        }
    }

    // Keep extensions loaded for harness-status reporting, but prevent an
    // executor from delegating onward. A brief can say it, but a brief is not
    // a mechanism.
    args.extend(["--exclude-tools".to_owned(), "subagent".to_owned()]);
    if let Some(tools) = tools {
        args.extend(["--tools".to_owned(), tools.join(",")]);
    } else if options.mode == PiMode::ReadOnly {
        args.extend(["--tools".to_owned(), "read,grep,find,ls".to_owned()]);
    }
    if options.context == PiContext::CleanRoom {
        args.extend([
            "--no-extensions".to_owned(),
            "--no-skills".to_owned(),
            "--no-context-files".to_owned(),
        ]);
    }
    // Same end-of-options marker as the other argument-prompt backends: a
    // brief opening with `- ` or `---` is otherwise read as a flag.
    if steerable {
        Ok(Invocation {
            program: "pi".into(),
            args,
            cwd: Some(repo.to_path_buf()),
            stdin: StdinSource::StreamPrompt(prompt),
        })
    } else {
        args.push("--".to_owned());
        args.push(prompt.clone());
        Invocation::from_argument_prompt("pi", args, Some(repo.to_path_buf()), prompt)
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
    if route.effort != OPENCODE_DEFAULT_EFFORT {
        bail!(
            "refused: {OPENCODE_PROGRAM} run cannot honor model {:?} at requested effort {:?}: OpenCode cannot honor any effort currently resolved by agent-routing because provider {:?} declares no variants",
            route.model,
            route.effort,
            route.provider
        )
    }
    let prompt = prompt.into();
    let mut args = vec![
        "run".to_owned(),
        "-m".to_owned(),
        format!("{}/{}", route.provider, route.model),
    ];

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
    args.push(prompt.clone());

    Invocation::from_argument_prompt(OPENCODE_PROGRAM, args, Some(repo.to_path_buf()), prompt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    use crate::route::{parse_route, route_command_args, RouteRequest};

    fn route(backend: &str) -> Route {
        Route {
            validated: Default::default(),
            selection_kind: crate::SelectionKind::Resolved,
            backend: backend.to_owned(),
            effort: "high".to_owned(),
            model: "example-model-1".to_owned(),
            profile: "implement".to_owned(),
            provider: "openai-codex".to_owned(),
            route_version: "5bf2abc9a675".to_owned(),
            stability: "stable".to_owned(),
            cross_pool: None,
            base_profile: None,
            canonical_model: None,
            backend_model: None,
            reason: None,
            direction: None,
            baseline: None,
        }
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
    fn codex_skips_the_git_repo_check_outside_the_workspace_sandbox() {
        for mode in [
            CodexMode::Fresh,
            CodexMode::Resume {
                session: CodexSession::Id("session-1".to_owned()),
            },
            CodexMode::Fork {
                session_id: "session-2".to_owned(),
            },
        ] {
            for sandbox in [CodexSandbox::ReadOnly, CodexSandbox::DangerFullAccess] {
                let invocation = build_codex_invocation(
                    &route("codex"),
                    Path::new("/task"),
                    sandbox,
                    mode.clone(),
                    None,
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
            None,
            "test",
        )
        .unwrap();
        assert!(!workspace.args.iter().any(|p| p == "--skip-git-repo-check"));
    }

    #[test]
    fn codex_fresh_emits_each_required_sandbox_and_reads_stdin() {
        for (sandbox, expected, skip) in [
            (CodexSandbox::ReadOnly, "read-only", true),
            (CodexSandbox::WorkspaceWrite, "workspace-write", false),
        ] {
            let invocation = build_codex_invocation(
                &route("codex"),
                Path::new("/repo"),
                sandbox,
                CodexMode::Fresh,
                None,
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
    fn codex_report_path_is_optional_and_precedes_prompt_marker() {
        let invocation = build_codex_invocation(
            &route("codex"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            CodexMode::Fresh,
            Some(Path::new("/home/user/report.txt")),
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
                "-o",
                "/home/user/report.txt",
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
            None,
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
            None,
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
            None,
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
            "OpenAI Codex\nversion: 1\nsession id: 01a04aeb-cc16-7be1-a0a6-70579d160267\nworking\n";
        assert_eq!(
            extract_codex_session_id(header),
            Some("01a04aeb-cc16-7be1-a0a6-70579d160267".to_owned())
        );
        assert_eq!(extract_codex_session_id("OpenAI Codex\nworking\n"), None);
    }

    #[test]
    fn claude_fresh_maps_access_to_permission_mode_and_keeps_one_prompt() {
        for (sandbox, permission) in [
            (CodexSandbox::ReadOnly, "plan"),
            (CodexSandbox::WorkspaceWrite, "bypassPermissions"),
        ] {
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
                .any(|pair| pair == ["--permission-mode", permission]));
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
            assert_eq!(invocation.stdin, StdinSource::Null);
            assert_prompt(&invocation, "brief");
        }
    }

    #[test]
    fn an_argument_prompt_is_preceded_by_the_end_of_options_marker() {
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
            let tail = &invocation.args[invocation.args.len() - 2..];
            assert_eq!(tail, ["--", brief]);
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
    fn claude_session_id_comes_only_from_stream_json() {
        let id = "00000000-0000-4000-8000-000000000001";
        let output =
            format!("noise session_id: {id}\n{{\"type\":\"result\",\"session_id\":\"{id}\"}}\n");
        assert_eq!(extract_claude_session_id(&output), Some(id.to_owned()));
        assert_eq!(
            extract_claude_session_id(&format!("session_id: {id}")),
            None
        );
        assert_eq!(
            extract_claude_session_id("{\"type\":\"result\",\"session_id\":\"bad\"}"),
            None
        );
    }

    #[test]
    fn claude_final_result_comes_from_the_last_result_record() {
        let output = concat!(
            "{\"type\":\"result\",\"result\":\"first\"}\n",
            "{\"type\":\"assistant\",\"message\":{}}\n",
            "{\"type\":\"result\",\"result\":\"finished\"}\n"
        );
        assert_eq!(extract_claude_result(output), Some("finished".to_owned()));
        assert_eq!(extract_claude_result("not json\n"), None);
    }

    #[test]
    fn pi_profile_shapes_select_default_access_and_sandbox_overrides_win() {
        let profiles = [
            ("implement", true),
            ("execute", true),
            ("computer-use", true),
            ("extract", false),
            ("explore", false),
            ("plan", false),
            ("review", false),
            ("design", false),
            ("generate", false),
        ];

        for (profile, write_shaped) in profiles {
            let invocation = build_pi_invocation(
                &route("pi"),
                Path::new("/repo"),
                PiOperationOptions::for_profile(profile, None, false),
                PiOperation::Fresh {
                    session_id: "profile-session".to_owned(),
                },
                "profile brief",
            )
            .unwrap();
            assert_eq!(
                invocation.args.iter().any(|argument| argument == "--tools"),
                !write_shaped,
                "unexpected default access for profile {profile}"
            );
        }

        for (explicit_sandbox, expected_write) in [
            (CodexSandbox::ReadOnly, false),
            (CodexSandbox::WorkspaceWrite, true),
        ] {
            for (profile, _) in profiles {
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
                assert_eq!(
                    invocation.args.iter().any(|argument| argument == "--tools"),
                    !expected_write,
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
                "--tools",
                "read,grep,find,ls",
                "--",
                "brief"
            ]
        );
        assert!(!invocation.args.iter().any(|arg| arg == "--no-extensions"));
        assert!(!invocation.args.iter().any(|arg| arg == "--no-skills"));
        assert!(!invocation
            .args
            .iter()
            .any(|arg| arg == "--no-context-files"));
        assert_eq!(invocation.stdin, StdinSource::Null);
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
        assert!(clean
            .args
            .windows(2)
            .any(|pair| pair == ["--tools", "read,grep,find,ls"]));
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
    fn opencode_fresh_uses_repository_cwd_and_argument_prompt_without_variant() {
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
            ["run", "-m", "opencode-go/fixture-model", "brief"]
        );
        assert_eq!(invocation.stdin, StdinSource::Null);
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
            selection_kind: crate::SelectionKind::Resolved,
            backend: "opencode".to_owned(),
            effort: effort.to_owned(),
            model: "fixture-model".to_owned(),
            profile: "extract:opencode-go".to_owned(),
            provider: "opencode-go".to_owned(),
            route_version: "fixture".to_owned(),
            stability: "experimental".to_owned(),
            cross_pool: None,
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
            None,
        )
        .unwrap();
        assert_eq!(claude, claude_default);
        assert_eq!(claude.args.last(), Some(&"brief".into()));
        assert_eq!(claude.stdin, StdinSource::Null);
        let claude_stream = build_claude_invocation_with_steering(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            "brief",
            true,
            None,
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
            None,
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
            None,
        )
        .unwrap();
        assert!(pi_stream
            .args
            .windows(2)
            .any(|part| part == ["--mode", "rpc"]));
        assert_eq!(pi_stream.stdin, StdinSource::StreamPrompt("brief".into()));
        assert!(!pi_stream.args.contains(&"-p".into()));
    }

    fn tools(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn pi_with_tools(options: PiOperationOptions, names: Option<&[&str]>) -> Invocation {
        let names = names.map(tools);
        build_pi_invocation_with_steering(
            &route("pi"),
            Path::new("/repo"),
            options,
            PiOperation::Fresh {
                session_id: "session".into(),
            },
            "brief",
            false,
            names.as_deref(),
        )
        .unwrap()
    }

    fn claude_with_tools(names: Option<&[&str]>) -> Result<Invocation> {
        let names = names.map(tools);
        build_claude_invocation_with_steering(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            "brief",
            false,
            names.as_deref(),
        )
    }

    fn tools_values(invocation: &Invocation) -> Vec<&str> {
        invocation
            .args
            .windows(2)
            .filter(|pair| pair[0] == "--tools")
            .map(|pair| pair[1].as_str())
            .collect()
    }

    #[test]
    fn pi_read_only_tools_replace_the_default_list() {
        let invocation = pi_with_tools(
            PiOperationOptions::read_only(),
            Some(&["read", "grep", "find", "ls", "bash"]),
        );
        assert_eq!(tools_values(&invocation), ["read,grep,find,ls,bash"]);
    }

    #[test]
    fn pi_write_mode_passes_tools() {
        let invocation = pi_with_tools(PiOperationOptions::write(), Some(&["read", "bash"]));
        assert_eq!(tools_values(&invocation), ["read,bash"]);
    }

    #[test]
    fn pi_without_tools_is_unchanged() {
        let invocation = pi_with_tools(PiOperationOptions::read_only(), None);
        assert_eq!(
            invocation.args,
            [
                "-p",
                "--provider",
                &route("pi").provider,
                "--model",
                &route("pi").model,
                "--thinking",
                &route("pi").effort,
                "--session-id",
                "session",
                "--exclude-tools",
                "subagent",
                "--tools",
                "read,grep,find,ls",
                "--",
                "brief",
            ]
        );
        assert!(tools_values(&pi_with_tools(PiOperationOptions::write(), None)).is_empty());
    }

    #[test]
    fn claude_tools_join_into_one_argument_before_the_prompt() {
        let invocation = claude_with_tools(Some(&["read", "grep", "find"])).unwrap();
        let tools = invocation
            .args
            .iter()
            .position(|arg| arg == "--tools=Read,Grep,Glob")
            .expect("joined --tools argument");
        let end = invocation.args.iter().position(|arg| arg == "--").unwrap();
        assert!(tools < end);
        assert!(!invocation.args.contains(&"--tools".to_owned()));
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
                Some(&tools(&["read"])),
            )
            .unwrap();
            let flag = invocation
                .args
                .iter()
                .position(|arg| arg == "--append-system-prompt")
                .unwrap_or_else(|| panic!("{mode:?} lacks --append-system-prompt"));
            assert_eq!(invocation.args[flag + 1], CLAUDE_HEADLESS_INSTRUCTION);
            assert_eq!(
                invocation
                    .args
                    .iter()
                    .filter(|arg| *arg == "--append-system-prompt")
                    .count(),
                1
            );
            if !steerable {
                assert_eq!(invocation.args.last().map(String::as_str), Some("brief"));
                let end = invocation.args.iter().position(|arg| arg == "--").unwrap();
                assert!(flag + 1 < end);
                assert_prompt(&invocation, "brief");
            }
        }
    }

    #[test]
    fn claude_refuses_ls() {
        let error = claude_with_tools(Some(&["read", "ls"])).unwrap_err();
        assert!(error
            .to_string()
            .contains("Claude cannot preserve tool restriction ls"));
    }

    #[test]
    fn claude_without_tools_is_unchanged() {
        let invocation = claude_with_tools(None).unwrap();
        let plain = build_claude_invocation(
            &route("claude"),
            Path::new("/repo"),
            CodexSandbox::ReadOnly,
            ClaudeMode::Fresh,
            "brief",
        )
        .unwrap();
        assert_eq!(invocation, plain);
        assert!(!invocation.args.iter().any(|arg| arg.starts_with("--tools")));
    }

    #[test]
    fn parse_tools_refuses_unknown_empty_and_duplicate_names() {
        assert_eq!(parse_tools("read,bash").unwrap(), tools(&["read", "bash"]));
        for bad in ["read,nope", "read,,bash", "", "read,read"] {
            assert!(parse_tools(bad).is_err(), "{bad}");
        }
        assert!(parse_tools("nope")
            .unwrap_err()
            .to_string()
            .contains("read, grep, find, ls, bash, edit, write"));
    }
}

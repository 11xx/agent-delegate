use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::process::{Command, Stdio};

/// The route selected by `agent-routing` for one task-shape profile.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct Route {
    pub backend: String,
    pub effort: String,
    pub model: String,
    pub profile: String,
    pub provider: String,
    pub route_version: String,
    pub stability: String,
}

/// Inputs for one invocation of the central route resolver.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RouteRequest {
    pub profile: String,
    pub backend: String,
    pub variant: Option<String>,
    pub allow_experimental: bool,
}

impl RouteRequest {
    pub fn new(profile: impl Into<String>, backend: impl Into<String>) -> Self {
        Self {
            profile: profile.into(),
            backend: backend.into(),
            variant: None,
            allow_experimental: false,
        }
    }
}

/// Build the argument vector for `agent-routing` without running it.
pub fn route_command_args(request: &RouteRequest) -> Vec<String> {
    let mut args = vec![
        "resolve".to_owned(),
        request.profile.clone(),
        "--backend".to_owned(),
        request.backend.clone(),
    ];

    if let Some(variant) = &request.variant {
        args.extend(["--variant".to_owned(), variant.clone()]);
    }
    if request.allow_experimental {
        args.push("--allow-experimental".to_owned());
    }
    args.push("--json".to_owned());
    args
}

/// Parse the resolver's JSON output behind a pure seam used by the tests.
pub fn parse_route(raw_json: &str) -> Result<Route> {
    serde_json::from_str(raw_json).context("parse agent-routing route JSON")
}

/// Resolve a route through the separate `agent-routing` policy CLI.
pub fn resolve_route(request: &RouteRequest) -> Result<Route> {
    let output = Command::new("agent-routing")
        .args(route_command_args(request))
        .stdin(Stdio::null())
        .output()
        .context("run agent-routing route resolver")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        if detail.is_empty() {
            bail!(
                "agent-routing route resolution failed with {}",
                output.status
            );
        }
        bail!(
            "agent-routing route resolution failed with {}: {detail}",
            output.status
        );
    }

    let stdout =
        String::from_utf8(output.stdout).context("agent-routing returned non-UTF-8 JSON")?;
    parse_route(&stdout)
}

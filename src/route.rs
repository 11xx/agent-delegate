use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::process::{Command, Stdio};

/// A witness that a route came from the resolver. It carries no data; its
/// only job is to be unnameable outside this crate.
#[derive(Debug, Clone, Default, Serialize, Eq, PartialEq)]
pub(crate) struct Resolved;

/// The route selected by `agent-routing` for one task-shape profile.
#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct Route {
    /// Present so a `Route` cannot be built outside this crate. Every field
    /// below is public to read, and a caller that could also write them could
    /// hand a model of its choosing straight to an invocation builder — which
    /// is the pool guard bypassed, since the guard lives in resolution. A
    /// route is therefore something the resolver returns, never something a
    /// caller asserts.
    #[serde(skip_serializing)]
    pub(crate) resolved: Resolved,
    pub backend: String,
    pub effort: String,
    pub model: String,
    pub profile: String,
    pub provider: String,
    pub route_version: String,
    pub stability: String,
    /// The plan whose allowance this route spends on a model another
    /// subscription already pays for. Present only when a caller crossed
    /// pools deliberately, because whoever reads a spent allowance later is
    /// looking for exactly that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_pool: Option<String>,
}

/// The JSON shape emitted by `agent-routing resolve --json`.
#[derive(Debug, Deserialize)]
pub(crate) struct RouteJson {
    backend: String,
    effort: String,
    model: String,
    profile: String,
    provider: String,
    route_version: String,
    stability: String,
    #[serde(default)]
    cross_pool: Option<String>,
}

impl From<RouteJson> for Route {
    fn from(route: RouteJson) -> Self {
        Self {
            resolved: Resolved,
            backend: route.backend,
            effort: route.effort,
            model: route.model,
            profile: route.profile,
            provider: route.provider,
            route_version: route.route_version,
            stability: route.stability,
            cross_pool: route.cross_pool,
        }
    }
}

/// Inputs for one invocation of the central route resolver.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RouteRequest {
    pub profile: String,
    pub backend: String,
    pub variant: Option<String>,
    pub allow_experimental: bool,
    pub allow_cross_pool: bool,
}

impl RouteRequest {
    pub fn new(profile: impl Into<String>, backend: impl Into<String>) -> Self {
        Self {
            profile: profile.into(),
            backend: backend.into(),
            variant: None,
            allow_experimental: false,
            allow_cross_pool: false,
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
    if request.allow_cross_pool {
        args.push("--allow-cross-pool".to_owned());
    }
    args.push("--json".to_owned());
    args
}

/// A refusal the resolver declined a route with, as data rather than prose.
///
/// The resolver prints prose for a person and this payload alone on the final
/// line of stderr. A caller that cannot tell one refusal from another works
/// around it, and the work-around is a hand-written invocation — the thing
/// this tool exists to remove.
/// The two route lists advise unsupported-backend refusals and are empty otherwise.
#[derive(Debug, Clone, Deserialize, Eq, PartialEq)]
pub struct Refusal {
    pub kind: String,
    pub message: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub plan: Option<String>,
    #[serde(default)]
    pub alternative: Option<String>,
    #[serde(default)]
    pub override_flag: Option<String>,
    #[serde(default)]
    pub profile_backends: Vec<String>,
    #[serde(default)]
    pub backend_routes: Vec<String>,
}

const REFUSAL_SCHEMA: &str = "agent-routing-refusal/1";

/// Read a refusal payload from the resolver's stderr, which carries it on the
/// last line. Anything else is left to the prose.
pub fn parse_refusal(stderr: &str) -> Option<Refusal> {
    let line = stderr.lines().rev().find(|line| !line.trim().is_empty())?;
    let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
    if value.get("schema").and_then(|schema| schema.as_str()) != Some(REFUSAL_SCHEMA) {
        return None;
    }
    Some(Refusal {
        kind: value.get("kind")?.as_str()?.to_owned(),
        message: value.get("message")?.as_str()?.to_owned(),
        model: field(&value, "model"),
        plan: field(&value, "plan"),
        alternative: field(&value, "alternative"),
        override_flag: field(&value, "override"),
        profile_backends: list_field(&value, "profile_backends"),
        backend_routes: list_field(&value, "backend_routes"),
    })
}

fn field(value: &serde_json::Value, key: &str) -> Option<String> {
    value.get(key)?.as_str().map(str::to_owned)
}

fn list_field(value: &serde_json::Value, key: &str) -> Vec<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Render a refusal as the thing a caller should do about it.
pub fn describe_refusal(refusal: &Refusal) -> String {
    match refusal.kind.as_str() {
        "pool" => {
            let model = refusal.model.as_deref().unwrap_or("that model");
            let plan = refusal.plan.as_deref().unwrap_or("this pool");
            let alternative = refusal
                .alternative
                .as_deref()
                .unwrap_or("the subscription that covers it");
            let flag = refusal
                .override_flag
                .as_deref()
                .unwrap_or("--allow-cross-pool");
            // Name a command rather than a subscription. A caller told only
            // where a model "belongs" cannot select a provider through this
            // tool, so the literal reading is to hand-write the backend
            // invocation — the workaround this wrapper exists to remove.
            format!(
                "refused by routing policy: {plan} does not serve {model}, which is paid for by \
                 {alternative}. Re-run with a backend that reaches it — \
                 `--backend codex` for the GPT tiers, `--backend claude` for the Claude models — \
                 or keep this route and pass {flag} to spend this pool's allowance deliberately."
            )
        }
        "stability" => {
            let flag = refusal
                .override_flag
                .as_deref()
                .unwrap_or("--allow-experimental");
            // The resolver's own message usually names the flag already;
            // repeating it reads as two different instructions.
            if refusal.message.contains(flag) {
                format!("refused by routing policy: {}", refusal.message)
            } else {
                format!(
                    "refused by routing policy: {}. Pass {flag} to opt in.",
                    refusal.message
                )
            }
        }
        "unknown-profile" | "unknown-variant" => {
            format!("no such route: {}", refusal.message)
        }
        "unsupported-backend" => {
            let mut rendered = format!("no such route: {}", refusal.message);
            if (!refusal.profile_backends.is_empty() || !refusal.backend_routes.is_empty())
                && !rendered.ends_with(['.', '!', '?'])
            {
                rendered.push('.');
            }
            if !refusal.profile_backends.is_empty() {
                let alternatives = refusal
                    .profile_backends
                    .iter()
                    .map(|backend| format!("`--backend {backend}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                rendered.push_str(&format!(
                    " This profile runs on these backends: {alternatives}."
                ));
            }
            if !refusal.backend_routes.is_empty() {
                let alternatives = refusal
                    .backend_routes
                    .iter()
                    .map(|route| match route.split_once(':') {
                        Some((profile, variant)) if !variant.is_empty() => {
                            format!("`--profile {profile} --variant {variant}`")
                        }
                        Some((profile, _)) => format!("`--profile {profile}`"),
                        None => format!("`--profile {route}`"),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                rendered.push_str(&format!(
                    " This backend serves these routes: {alternatives}."
                ));
            }
            rendered
        }
        "manifest-invalid" => format!("routing manifests are invalid: {}", refusal.message),
        _ => format!("refused by routing policy: {}", refusal.message),
    }
}

/// Parse JSON obtained directly from the resolver process.
pub(crate) fn parse_route(raw_json: &str) -> Result<Route> {
    let route: RouteJson =
        serde_json::from_str(raw_json).context("parse agent-routing route JSON")?;
    Ok(route.into())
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
        if let Some(refusal) = parse_refusal(&stderr) {
            bail!("{}", describe_refusal(&refusal));
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The refusals a caller must act on differently, each rendered as what to
    /// do rather than as a failed subprocess.
    #[test]
    fn a_pool_refusal_names_the_model_the_plan_and_the_alternative() {
        let stderr = concat!(
            "agent-routing: cannot resolve profile 'review' for backend 'pi': refused\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"pool","message":"m","model":"frontier-model-1","plan":"GOAT, a small flat subscription","alternative":"openai-codex","override":"--allow-cross-pool"}"#,
            "\n"
        );
        let refusal = parse_refusal(stderr).expect("payload on the last line");
        assert_eq!(refusal.kind, "pool");
        let rendered = describe_refusal(&refusal);
        assert!(rendered.contains("frontier-model-1"), "{rendered}");
        assert!(
            rendered.contains("GOAT, a small flat subscription"),
            "{rendered}"
        );
        assert!(rendered.contains("openai-codex"), "{rendered}");
        assert!(rendered.contains("--allow-cross-pool"), "{rendered}");
    }

    #[test]
    fn a_stability_refusal_names_the_flag_that_opts_in() {
        let stderr = concat!(
            "prose\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"stability","message":"profile 'generate' is experimental","override":"--allow-experimental"}"#,
            "\n"
        );
        let rendered = describe_refusal(&parse_refusal(stderr).unwrap());
        assert!(rendered.contains("--allow-experimental"), "{rendered}");
        assert_eq!(
            rendered.matches("--allow-experimental").count(),
            1,
            "{rendered}"
        );
    }

    #[test]
    fn an_unknown_route_reads_as_a_caller_error() {
        let stderr = concat!(
            "prose\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"unknown-variant","message":"profile 'review' has no variant 'nope'"}"#,
            "\n"
        );
        let rendered = describe_refusal(&parse_refusal(stderr).unwrap());
        assert!(rendered.starts_with("no such route:"), "{rendered}");
    }

    #[test]
    fn an_unsupported_backend_refusal_names_a_runnable_alternative() {
        let stderr = concat!(
            "agent-routing: cannot resolve profile 'implement' for backend 'claude'\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"unsupported-backend","message":"profile 'implement' is not available for backend 'claude'","profile_backends":["codex","pi"],"backend_routes":["design","implement:opus"]}"#,
            "\n"
        );
        let rendered = describe_refusal(&parse_refusal(stderr).unwrap());
        assert!(rendered.contains("--backend codex"), "{rendered}");
        assert!(rendered.contains("--backend pi"), "{rendered}");
        assert!(rendered.contains("--profile design"), "{rendered}");
        assert!(
            rendered.contains("--profile implement --variant opus"),
            "{rendered}"
        );
    }

    #[test]
    fn a_route_label_with_an_empty_variant_renders_as_its_profile() {
        let stderr = concat!(
            "prose\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"unsupported-backend","message":"m","backend_routes":["design:"]}"#,
            "\n"
        );
        let rendered = describe_refusal(&parse_refusal(stderr).unwrap());
        assert!(rendered.contains("`--profile design`"), "{rendered}");
        assert!(!rendered.contains("--variant"), "{rendered}");
    }

    #[test]
    fn an_unsupported_backend_refusal_without_alternatives_stays_terse() {
        let message = "profile 'implement' is not available for backend 'claude'";
        let stderr = format!(
            "prose\n{{\"schema\":\"agent-routing-refusal/1\",\"kind\":\"unsupported-backend\",\"message\":\"{message}\"}}\n"
        );
        let rendered = describe_refusal(&parse_refusal(&stderr).unwrap());
        assert_eq!(rendered, format!("no such route: {message}"));
    }

    #[test]
    fn refusal_lists_tolerate_malformed_shapes() {
        let stderr = concat!(
            "prose\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"unsupported-backend","message":"m","profile_backends":"codex","backend_routes":["design",7]}"#,
            "\n"
        );
        let refusal = parse_refusal(stderr).expect("malformed advice does not hide a refusal");
        assert!(refusal.profile_backends.is_empty());
        assert!(refusal.backend_routes.is_empty());
    }

    #[test]
    fn stderr_without_a_payload_is_left_to_its_prose() {
        assert!(parse_refusal("agent-routing: something went wrong\n").is_none());
        assert!(parse_refusal(r#"{"schema":"something-else/1","kind":"pool"}"#).is_none());
        assert!(parse_refusal("").is_none());
    }

    /// The pool guard sits behind route resolution, so it can only be bypassed
    /// by a dispatch that never resolves. Two things prevent one. A request
    /// carries a profile, a backend, and a variant, and nothing else reaches
    /// the resolver — which this test asserts. And a `Route` cannot be built
    /// outside this crate at all, because it carries a private witness, so a
    /// caller cannot assemble one from strings of its own and hand it to an
    /// invocation builder. The integration test exercises that second half at
    /// the outside-crate boundary.
    #[test]
    fn a_request_cannot_name_a_model_or_provider_directly() {
        let request = RouteRequest::new("implement", "codex");
        let rendered = format!("{:?}", route_command_args(&request));
        assert!(
            !rendered.contains("--model") && !rendered.contains("--provider"),
            "a resolver request must not carry a model or provider: {rendered}"
        );
        let RouteRequest {
            profile: _,
            backend: _,
            variant: _,
            allow_experimental: _,
            allow_cross_pool: _,
        } = request;
    }

    #[test]
    fn the_cross_pool_opt_in_reaches_the_resolver() {
        let mut request = RouteRequest::new("review", "pi");
        request.allow_cross_pool = true;
        assert!(route_command_args(&request).contains(&"--allow-cross-pool".to_owned()));
        assert!(!route_command_args(&RouteRequest::new("review", "pi"))
            .contains(&"--allow-cross-pool".to_owned()));
    }
}

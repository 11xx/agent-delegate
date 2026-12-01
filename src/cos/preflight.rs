//! Single-pass CoS preflight diagnostics and observed model catalog listing.
//!
//! Evaluates all local and runtime prerequisites in one pass—even when the
//! Local control API is off or `cos-bridge` is absent—so callers receive a
//! complete checklist of required CoS settings toggles instead of hitting gates
//! sequentially.

use super::bridge_path;
use super::http::{inspect_credentials, resolve_data_dir, ControlClient, CredentialStatus};
use super::policy::{
    alias_collisions, check_worker_policy, effort_label, evaluate_freshness, first_pro_target,
    first_standard_target, load_catalog_prefer_live, now_unix_ms, read_local_json,
    read_worker_defaults, resolve_target, AliasCollision, CatalogFreshness, CatalogModel,
    CatalogSource, ModelCatalog, ModelSelection, ResolvedTarget, MODEL_FRESHNESS,
};
use anyhow::Result;
use clap::ValueEnum;
use serde::Serialize;
use serde_json::{json, Value};
use std::path::Path;
use std::time::Duration;

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Readiness scope used to compute `ok` and exit status for `cos preflight`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PreflightScope {
    /// Require both `ask` and `delegate` paths to be ready.
    All,
    /// Require only read-only Local control API access (`health`, `status`, `models`, `sessions`).
    Read,
    /// Require single-shot `cos ask` readiness (no worker toggle or worker defaults needed).
    Ask,
    /// Require multi-agent worker `cos delegate` readiness (`cos-bridge`, Workers, worker defaults).
    Delegate,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReadinessSummary {
    pub read: bool,
    pub ask: bool,
    pub delegate: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BridgePreflight {
    pub installed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// Browser extension bridge status reported by `GET /v1/status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BrowserBridgeStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paired: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub present: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_state: Option<String>,
}

impl BrowserBridgeStatus {
    /// Parse `bridge` and `connection` status fields from a `GET /v1/status` payload.
    pub fn from_status_json(value: &Value) -> Option<Self> {
        let bridge = value.get("bridge")?;
        let status = Self {
            running: bridge.get("running").and_then(Value::as_bool),
            paired: bridge.get("paired").and_then(Value::as_bool),
            present: bridge.get("present").and_then(Value::as_bool),
            connection_state: value
                .get("connection")
                .and_then(|c| c.get("state"))
                .and_then(Value::as_str)
                .map(str::to_owned),
        };
        if status.running.is_none()
            && status.paired.is_none()
            && status.present.is_none()
            && status.connection_state.is_none()
        {
            return None;
        }
        Some(status)
    }

    /// True when CoS explicitly reports the browser extension bridge is not connected.
    pub fn is_disconnected(&self) -> bool {
        self.present == Some(false) || self.running == Some(false) || self.paired == Some(false)
    }

    /// Human-readable summary of bridge flags.
    pub fn describe(&self) -> String {
        let fmt_opt = |v: Option<bool>| match v {
            Some(true) => "true",
            Some(false) => "false",
            None => "unknown",
        };
        let mut parts = vec![
            format!("present={}", fmt_opt(self.present)),
            format!("running={}", fmt_opt(self.running)),
            format!("paired={}", fmt_opt(self.paired)),
        ];
        if let Some(state) = &self.connection_state {
            parts.push(format!("connection={state}"));
        }
        parts.join(", ")
    }
}

/// Probe `GET /v1/status` for browser extension liveness; returns `None` when
/// the endpoint is absent or omits `bridge` fields.
pub fn probe_browser_bridge(
    client: &ControlClient,
    timeout: Duration,
) -> Option<BrowserBridgeStatus> {
    let status = client.get_json("/v1/status", timeout).ok()?;
    BrowserBridgeStatus::from_status_json(&status)
}

#[derive(Debug, Clone, Serialize)]
pub struct ControlApiPreflight {
    pub config_enabled: Option<bool>,
    pub config_allow_actions: Option<bool>,
    pub endpoint_present: bool,
    pub token_present: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    pub reachable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_actions_enabled: Option<bool>,
    pub has_inputs_action: bool,
    pub has_worker_routes: bool,
    pub has_models_route: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub browser_bridge: Option<BrowserBridgeStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkersPreflight {
    pub config_enabled: Option<bool>,
    pub default_model: String,
    pub default_reasoning: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelsPreflight {
    pub source: Option<CatalogSource>,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub age_hours: Option<f64>,
    pub freshness_limit_hours: u64,
    pub fresh: bool,
    pub count: usize,
    pub available: Vec<CatalogModel>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub alias_collisions: Vec<AliasCollision>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PolicySummary {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<ResolvedTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PreflightCheck {
    pub id: &'static str,
    pub scopes: &'static [&'static str],
    pub ok: bool,
    pub status: &'static str,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
}

fn check_applies_to_scope(check: &PreflightCheck, scope: PreflightScope) -> bool {
    match scope {
        PreflightScope::All => true,
        PreflightScope::Read => check.scopes.contains(&"read"),
        PreflightScope::Ask => check.scopes.contains(&"ask"),
        PreflightScope::Delegate => check.scopes.contains(&"delegate"),
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PreflightReport {
    pub schema: &'static str,
    pub ok: bool,
    pub scope: PreflightScope,
    pub data_dir: String,
    pub ready: ReadinessSummary,
    pub bridge: BridgePreflight,
    pub control_api: ControlApiPreflight,
    pub workers: WorkersPreflight,
    pub models: ModelsPreflight,
    pub ask_policy: PolicySummary,
    pub worker_policy: PolicySummary,
    pub checks: Vec<PreflightCheck>,
    pub checklist: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub advisories: Vec<String>,
}

/// Evaluate all CoS prerequisites in a single pass.
pub fn run_preflight(
    explicit_data_dir: Option<&Path>,
    selection: &ModelSelection,
    scope: PreflightScope,
) -> PreflightReport {
    run_preflight_at(explicit_data_dir, selection, scope, None)
}

pub fn run_preflight_at(
    explicit_data_dir: Option<&Path>,
    selection: &ModelSelection,
    scope: PreflightScope,
    now_override_ms: Option<u64>,
) -> PreflightReport {
    let mut checks = Vec::new();
    let mut checklist = Vec::new();
    let mut advisories = Vec::new();
    let mut push_check = |check: PreflightCheck| {
        if !check.ok && check_applies_to_scope(&check, scope) {
            if let Some(action) = &check.action {
                if !checklist.contains(action) {
                    checklist.push(action.clone());
                }
            }
        }
        checks.push(check);
    };

    // 1. cos-bridge CLI availability (required for worker broker forwarding, not `cos ask`).
    let bridge_found = bridge_path();
    let bridge = BridgePreflight {
        installed: bridge_found.is_some(),
        path: bridge_found.map(|p| p.display().to_string()),
    };
    push_check(PreflightCheck {
        id: "bridge_cli",
        scopes: &["delegate"],
        ok: bridge.installed,
        status: if bridge.installed { "ok" } else { "missing" },
        detail: match &bridge.path {
            Some(path) => format!("cos-bridge executable found at {path}"),
            None => "cos-bridge is not installed or executable on PATH (required for worker commands; not required for `cos ask`)".to_owned(),
        },
        action: (!bridge.installed).then(|| {
            "Install cos-bridge explicitly on PATH from https://github.com/abdulsalamgs/cos-bridge (only needed for worker commands; `cos ask` uses CoS's Local control API directly)".to_owned()
        }),
    });

    // 2. Data directory + config.json
    let data_dir = match resolve_data_dir(explicit_data_dir) {
        Ok(dir) => dir,
        Err(error) => {
            push_check(PreflightCheck {
                id: "data_dir",
                scopes: &["read", "ask", "delegate"],
                ok: false,
                status: "missing",
                detail: error.to_string(),
                action: Some("Pass --data-dir DIR or set HOME / XDG_CONFIG_HOME".to_owned()),
            });
            return PreflightReport {
                schema: "agent-delegate-cos-preflight/1",
                ok: false,
                scope,
                data_dir: String::new(),
                ready: ReadinessSummary {
                    read: false,
                    ask: false,
                    delegate: false,
                },
                bridge,
                control_api: ControlApiPreflight {
                    config_enabled: None,
                    config_allow_actions: None,
                    endpoint_present: false,
                    token_present: false,
                    port: None,
                    reachable: false,
                    app_version: None,
                    live_actions_enabled: None,
                    has_inputs_action: false,
                    has_worker_routes: false,
                    has_models_route: false,
                    browser_bridge: None,
                    error: Some(error.to_string()),
                },
                workers: WorkersPreflight {
                    config_enabled: None,
                    default_model: String::new(),
                    default_reasoning: String::new(),
                },
                models: ModelsPreflight {
                    source: None,
                    path: String::new(),
                    observed_at_ms: None,
                    age_hours: None,
                    freshness_limit_hours: MODEL_FRESHNESS.as_secs() / 3600,
                    fresh: false,
                    count: 0,
                    available: Vec::new(),
                    alias_collisions: Vec::new(),
                    error: Some(error.to_string()),
                },
                ask_policy: PolicySummary {
                    ok: false,
                    target: None,
                    error: Some(error.to_string()),
                },
                worker_policy: PolicySummary {
                    ok: false,
                    target: None,
                    error: Some(error.to_string()),
                },
                checks,
                checklist,
                advisories,
            };
        }
    };

    let config_path = data_dir.join("config.json");
    let config_value = read_local_json(&config_path).ok();
    let config_control_enabled = config_value
        .as_ref()
        .and_then(|c| c.get("controlApi"))
        .and_then(|api| api.get("enabled"))
        .and_then(Value::as_bool);
    let config_allow_actions = config_value
        .as_ref()
        .and_then(|c| c.get("controlApi"))
        .and_then(|api| api.get("allowActions"))
        .and_then(Value::as_bool)
        .map(|allow| allow && config_control_enabled.unwrap_or(false));

    let worker_defaults = config_value
        .as_ref()
        .and_then(|c| read_worker_defaults(c).ok());
    let workers_config_enabled = config_value
        .as_ref()
        .and_then(|c| c.get("multiAgent"))
        .and_then(|ma| ma.get("enabled"))
        .and_then(Value::as_bool);

    // 3. Control API credentials + live probe
    let mut control_api = ControlApiPreflight {
        config_enabled: config_control_enabled,
        config_allow_actions,
        endpoint_present: false,
        token_present: false,
        port: None,
        reachable: false,
        app_version: None,
        live_actions_enabled: None,
        has_inputs_action: false,
        has_worker_routes: false,
        has_models_route: false,
        browser_bridge: None,
        error: None,
    };

    let mut live_client: Option<ControlClient> = None;
    match inspect_credentials(&data_dir) {
        CredentialStatus::Ready(creds) => {
            control_api.endpoint_present = true;
            control_api.token_present = true;
            control_api.port = Some(creds.port);
            let client = ControlClient::new(creds);
            match client.get_json("/v1/health", PROBE_TIMEOUT) {
                Ok(health) => {
                    control_api.reachable = true;
                    control_api.app_version = health
                        .get("appVersion")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    control_api.live_actions_enabled = health
                        .get("actions")
                        .and_then(|a| a.get("enabled"))
                        .and_then(Value::as_bool);
                    let routes = health.get("routes").and_then(Value::as_array);
                    let action_routes = health
                        .get("actions")
                        .and_then(|a| a.get("routes"))
                        .and_then(Value::as_array);
                    control_api.has_models_route = routes
                        .is_some_and(|list| list.iter().any(|r| r.as_str() == Some("/v1/models")));
                    control_api.has_inputs_action = action_routes.is_some_and(|list| {
                        list.iter().any(|r| r.as_str() == Some("POST /v1/inputs"))
                    });
                    control_api.has_worker_routes = routes.is_some_and(|list| {
                        list.iter()
                            .any(|r| r.as_str() == Some("/v1/workers/{ownerId}"))
                    }) && action_routes.is_some_and(|list| {
                        list.iter()
                            .any(|r| r.as_str() == Some("POST /v1/workers/{ownerId}/spawn"))
                    });
                    control_api.browser_bridge = probe_browser_bridge(&client, PROBE_TIMEOUT);
                    live_client = Some(client);
                }
                Err(error) => {
                    control_api.error = Some(error.to_string());
                }
            }
        }
        CredentialStatus::Disabled {
            endpoint_present,
            token_present,
            reason,
        }
        | CredentialStatus::Invalid {
            endpoint_present,
            token_present,
            reason,
        } => {
            control_api.endpoint_present = endpoint_present;
            control_api.token_present = token_present;
            control_api.error = Some(reason);
        }
    }

    let api_enabled_ok = control_api.reachable || control_api.config_enabled == Some(true);
    push_check(PreflightCheck {
        id: "control_api_enabled",
        scopes: &["read", "ask", "delegate"],
        ok: api_enabled_ok,
        status: if api_enabled_ok { "ok" } else { "disabled" },
        detail: if control_api.reachable {
            format!(
                "Local control API is reachable on 127.0.0.1:{}",
                control_api.port.unwrap_or(0)
            )
        } else if control_api.config_enabled == Some(true) {
            "Local control API is enabled in config.json".to_owned()
        } else {
            "Local control API is disabled in CoS config.json (controlApi.enabled is false)"
                .to_owned()
        },
        action: (!api_enabled_ok).then(|| {
            "Enable Local control API in CoS Settings → General → For developers".to_owned()
        }),
    });

    push_check(PreflightCheck {
        id: "control_api_runtime",
        scopes: &["read", "ask", "delegate"],
        ok: control_api.reachable,
        status: if control_api.reachable {
            "ok"
        } else if !control_api.endpoint_present || !control_api.token_present {
            "missing"
        } else {
            "unreachable"
        },
        detail: if control_api.reachable {
            match &control_api.app_version {
                Some(v) => format!("CoS {v} Local control API answered /v1/health"),
                None => "CoS Local control API answered /v1/health".to_owned(),
            }
        } else {
            control_api
                .error
                .clone()
                .unwrap_or_else(|| "CoS Local control API is unreachable".to_owned())
        },
        action: (!control_api.reachable).then(|| {
            if !api_enabled_ok {
                "Enable Local control API in CoS Settings → General → For developers".to_owned()
            } else {
                "Start Chat On Steroids (or toggle Local control API off and on in CoS Settings → General → For developers)".to_owned()
            }
        }),
    });

    let allow_actions_ok = control_api
        .live_actions_enabled
        .or(control_api.config_allow_actions)
        .unwrap_or(false);
    push_check(PreflightCheck {
        id: "control_api_allow_actions",
        scopes: &["ask", "delegate"],
        ok: allow_actions_ok,
        status: if allow_actions_ok { "ok" } else { "disabled" },
        detail: if allow_actions_ok {
            "Allow actions is enabled on CoS's Local control API".to_owned()
        } else {
            "Allow actions is disabled (required for `cos ask` and `cos delegate`)".to_owned()
        },
        action: (!allow_actions_ok)
            .then(|| "Enable Allow actions in CoS Settings → General → For developers".to_owned()),
    });

    if control_api.reachable && !control_api.has_inputs_action {
        push_check(PreflightCheck {
            id: "control_api_inputs_route",
            scopes: &["ask"],
            ok: false,
            status: "missing",
            detail: "CoS Local control API does not advertise POST /v1/inputs".to_owned(),
            action: Some(
                "Update Chat On Steroids to a build that advertises POST /v1/inputs on its Local control API"
                    .to_owned(),
            ),
        });
    }
    if control_api.reachable && !control_api.has_worker_routes {
        push_check(PreflightCheck {
            id: "control_api_worker_routes",
            scopes: &["delegate"],
            ok: false,
            status: "missing",
            detail: "CoS Local control API does not advertise /v1/workers/{ownerId} routes"
                .to_owned(),
            action: Some(
                "Update Chat On Steroids to a build that advertises /v1/workers/{ownerId} routes"
                    .to_owned(),
            ),
        });
    }

    let browser_bridge_ok = match &control_api.browser_bridge {
        Some(status) if status.is_disconnected() => {
            push_check(PreflightCheck {
                id: "browser_bridge",
                scopes: &["ask", "delegate"],
                ok: false,
                status: "disconnected",
                detail: format!(
                    "CoS browser extension bridge is not connected ({})",
                    status.describe()
                ),
                action: Some(
                    "Open Chrome/Chromium with the Chat On Steroids browser extension enabled, paired, and signed in to chatgpt.com so GET /v1/status reports bridge.present=true".to_owned(),
                ),
            });
            false
        }
        Some(status) => {
            push_check(PreflightCheck {
                id: "browser_bridge",
                scopes: &["ask", "delegate"],
                ok: true,
                status: "ok",
                detail: format!(
                    "CoS browser extension bridge is connected ({})",
                    status.describe()
                ),
                action: None,
            });
            true
        }
        None => true,
    };

    // Background-window advisory for minimized/unfocused Chrome windows on Wayland/Linux.
    let bg_chats = config_value
        .as_ref()
        .and_then(|c| c.get("ui"))
        .and_then(|ui| ui.get("backgroundChats"))
        .and_then(Value::as_bool);
    let bg_placement = config_value
        .as_ref()
        .and_then(|c| c.get("ui"))
        .and_then(|ui| ui.get("backgroundPlacement"))
        .and_then(Value::as_str);
    if bg_chats == Some(true) && bg_placement == Some("window") {
        let advisory = "CoS is configured with ui.backgroundChats=true and ui.backgroundPlacement=\"window\"; minimized or unfocused background Chrome windows can cause Radix model-picker timeouts on Wayland/Linux when switching models. Consider foreground tabs (backgroundChats=false), tab groups (backgroundPlacement=\"group\"), or `cos ask --use-chatgpt-default`.".to_owned();
        advisories.push(advisory.clone());
        push_check(PreflightCheck {
            id: "background_window_advisory",
            scopes: &["ask", "delegate"],
            ok: true,
            status: "warning",
            detail: advisory,
            action: Some(
                "Set CoS background chat placement to tab groups or disable background chats, or pass --use-chatgpt-default on `cos ask`".to_owned(),
            ),
        });
    }

    // 4. Workers (multiAgent) config toggle
    let workers_enabled_ok = workers_config_enabled.unwrap_or(false);
    let workers = WorkersPreflight {
        config_enabled: workers_config_enabled,
        default_model: worker_defaults
            .as_ref()
            .map(|d| d.default_model.clone())
            .unwrap_or_default(),
        default_reasoning: worker_defaults
            .as_ref()
            .map(|d| d.default_reasoning.clone())
            .unwrap_or_default(),
    };
    push_check(PreflightCheck {
        id: "workers_enabled",
        scopes: &["delegate"],
        ok: workers_enabled_ok,
        status: if workers_enabled_ok { "ok" } else { "disabled" },
        detail: if workers_enabled_ok {
            "Sub-agents (Workers) are enabled in CoS config.json".to_owned()
        } else {
            "Sub-agents (Workers) are disabled in CoS config.json (multiAgent.enabled is false; required for `cos delegate`, not required for `cos ask`)".to_owned()
        },
        action: (!workers_enabled_ok).then(|| {
            "Enable Sub-agents (Workers) in CoS Home / Settings → Agents & automation (only needed for `cos delegate`)".to_owned()
        }),
    });

    // 5. Model catalog (prefer live /v1/models with local alias merging; fall back to state/chat-models.json)
    let catalog_path = data_dir.join("state/chat-models.json");
    let catalog_result: Result<ModelCatalog> = load_catalog_prefer_live(
        live_client.as_ref(),
        control_api.has_models_route,
        &data_dir,
        PROBE_TIMEOUT,
    );

    let mut models_fresh = false;
    let mut models_preflight = ModelsPreflight {
        source: None,
        path: catalog_path.display().to_string(),
        observed_at_ms: None,
        age_hours: None,
        freshness_limit_hours: MODEL_FRESHNESS.as_secs() / 3600,
        fresh: false,
        count: 0,
        available: Vec::new(),
        alias_collisions: Vec::new(),
        error: None,
    };

    let loaded_catalog = match catalog_result {
        Ok(catalog) => {
            // Sample wall clock after live /v1/models retrieval so fresh observations never look future-dated.
            let now_ms = now_override_ms.unwrap_or_else(|| now_unix_ms().unwrap_or(0));
            let freshness = evaluate_freshness(catalog.observed_at_ms, now_ms);
            let collisions = alias_collisions(&catalog);
            models_fresh = freshness.is_fresh() && !catalog.models.is_empty();
            models_preflight.source = Some(catalog.source);
            models_preflight.observed_at_ms = catalog.observed_at_ms;
            models_preflight.age_hours = freshness.age_hours().map(|h| (h * 10.0).round() / 10.0);
            models_preflight.fresh = models_fresh;
            models_preflight.count = catalog.models.len();
            models_preflight.available = catalog.models.clone();
            models_preflight.alias_collisions = collisions.clone();

            if !collisions.is_empty() {
                let summary = collisions
                    .iter()
                    .map(|c| match &c.unambiguous_alternative {
                        Some(alt) => format!("{} (use {})", c.model_id, alt),
                        None => c.model_id.clone(),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let detail = format!(
                    "CoS model catalog has alias collisions that CoS rejects with 409 model_unknown: {summary}; agent-delegate automatically prefers unambiguous IDs"
                );
                advisories.push(detail.clone());
                push_check(PreflightCheck {
                    id: "model_alias_collisions",
                    scopes: &["ask", "delegate"],
                    ok: true,
                    status: "warning",
                    detail,
                    action: None,
                });
            }

            let (status, detail, action) = if catalog.models.is_empty() {
                (
                    "missing",
                    "CoS model catalog contains no observed models".to_owned(),
                    Some("Click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models".to_owned()),
                )
            } else {
                match &freshness {
                    CatalogFreshness::Fresh { .. } => (
                        "ok",
                        format!(
                            "{} models observed {:.1}h ago (within 72h limit)",
                            catalog.models.len(),
                            freshness.age_hours().unwrap_or(0.0)
                        ),
                        None,
                    ),
                    CatalogFreshness::Stale { .. } => {
                        let hours = freshness.age_hours().unwrap_or(0.0);
                        models_preflight.error =
                            Some(format!("model catalog is {hours:.1}h old (limit is 72h)"));
                        (
                            "stale",
                            format!(
                                "state/chat-models.json is {hours:.1}h old (exceeds 72h freshness limit)"
                            ),
                            Some("Click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models".to_owned()),
                        )
                    }
                    CatalogFreshness::Future { .. } => {
                        models_preflight.error =
                            Some("model catalog has a future observedAt timestamp".to_owned());
                        (
                            "stale",
                            "model catalog has a future observedAt timestamp".to_owned(),
                            Some("Click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models".to_owned()),
                        )
                    }
                    CatalogFreshness::MissingTimestamp => {
                        models_preflight.error =
                            Some("model catalog has no observedAt timestamp".to_owned());
                        (
                            "stale",
                            "model catalog has no observedAt timestamp".to_owned(),
                            Some("Click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models".to_owned()),
                        )
                    }
                }
            };
            push_check(PreflightCheck {
                id: "model_catalog",
                scopes: &["ask", "delegate"],
                ok: models_fresh,
                status,
                detail,
                action,
            });
            Some(catalog)
        }
        Err(error) => {
            models_preflight.error = Some(error.to_string());
            push_check(PreflightCheck {
                id: "model_catalog",
                scopes: &["ask", "delegate"],
                ok: false,
                status: "missing",
                detail: error.to_string(),
                action: Some("Click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models".to_owned()),
            });
            None
        }
    };

    // 6. Single-shot `cos ask` policy evaluation (does NOT require worker defaults)
    let ask_policy = match &loaded_catalog {
        Some(catalog) => match resolve_target(catalog, selection) {
            Ok(target) => {
                push_check(PreflightCheck {
                    id: "ask_model_policy",
                    scopes: &["ask"],
                    ok: true,
                    status: "ok",
                    detail: format!(
                        "`cos ask` will send {} ({}) at {} per request",
                        target.label, target.id, target.effort
                    ),
                    action: None,
                });
                PolicySummary {
                    ok: true,
                    target: Some(target),
                    error: None,
                }
            }
            Err(error) => {
                push_check(PreflightCheck {
                    id: "ask_model_policy",
                    scopes: &["ask"],
                    ok: false,
                    status: "mismatch",
                    detail: error.to_string(),
                    action: Some(error.to_string()),
                });
                PolicySummary {
                    ok: false,
                    target: None,
                    error: Some(error.to_string()),
                }
            }
        },
        None => PolicySummary {
            ok: false,
            target: None,
            error: Some("model catalog unavailable".to_owned()),
        },
    };

    // 7. Worker `cos delegate` default model/reasoning alignment
    let worker_policy = match (&loaded_catalog, &worker_defaults) {
        (Some(catalog), Some(defaults)) => {
            match check_worker_policy(catalog, defaults, selection) {
                Ok(target) => {
                    push_check(PreflightCheck {
                        id: "worker_model_policy",
                        scopes: &["delegate"],
                        ok: true,
                        status: "ok",
                        detail: format!(
                            "CoS worker defaults match {} ({}) at {}",
                            target.label, target.id, target.effort
                        ),
                        action: None,
                    });
                    PolicySummary {
                        ok: true,
                        target: Some(target),
                        error: None,
                    }
                }
                Err(error) => {
                    let action = suggested_worker_action(catalog, selection, &error.to_string());
                    push_check(PreflightCheck {
                        id: "worker_model_policy",
                        scopes: &["delegate"],
                        ok: false,
                        status: "mismatch",
                        detail: error.to_string(),
                        action: Some(action),
                    });
                    PolicySummary {
                        ok: false,
                        target: None,
                        error: Some(error.to_string()),
                    }
                }
            }
        }
        (None, _) => {
            push_check(PreflightCheck {
                id: "worker_model_policy",
                scopes: &["delegate"],
                ok: false,
                status: "missing",
                detail: "cannot verify CoS worker defaults without a model catalog".to_owned(),
                action: None,
            });
            PolicySummary {
                ok: false,
                target: None,
                error: Some("model catalog unavailable".to_owned()),
            }
        }
        (Some(_), None) => {
            push_check(PreflightCheck {
                id: "worker_model_policy",
                scopes: &["delegate"],
                ok: false,
                status: "missing",
                detail: format!(
                    "cannot read multiAgent settings from {}",
                    config_path.display()
                ),
                action: Some(format!(
                    "Verify CoS config exists at {}",
                    config_path.display()
                )),
            });
            PolicySummary {
                ok: false,
                target: None,
                error: Some("CoS multi-agent settings unavailable".to_owned()),
            }
        }
    };

    let read_ready = control_api.reachable;
    let ask_ready = read_ready
        && allow_actions_ok
        && control_api.has_inputs_action
        && browser_bridge_ok
        && models_fresh
        && ask_policy.ok;
    let delegate_ready = bridge.installed
        && read_ready
        && allow_actions_ok
        && control_api.has_worker_routes
        && browser_bridge_ok
        && workers_enabled_ok
        && models_fresh
        && worker_policy.ok;

    let ok = match scope {
        PreflightScope::Read => read_ready,
        PreflightScope::Ask => ask_ready,
        PreflightScope::Delegate => delegate_ready,
        PreflightScope::All => ask_ready && delegate_ready,
    };

    PreflightReport {
        schema: "agent-delegate-cos-preflight/1",
        ok,
        scope,
        data_dir: data_dir.display().to_string(),
        ready: ReadinessSummary {
            read: read_ready,
            ask: ask_ready,
            delegate: delegate_ready,
        },
        bridge,
        control_api,
        workers,
        models: models_preflight,
        ask_policy,
        worker_policy,
        checks,
        checklist,
        advisories,
    }
}

fn suggested_worker_action(
    catalog: &ModelCatalog,
    selection: &ModelSelection,
    fallback: &str,
) -> String {
    if let Ok(target) = resolve_target(catalog, selection) {
        format!(
            "Set Default sub-agent model to {} ({}) and Default sub-agent reasoning to {} ({}) in CoS Settings → Agents & automation → Models (or use `agent-delegate cos ask` for per-request model selection)",
            target.label,
            target.id,
            effort_label(&target.effort),
            target.effort
        )
    } else {
        fallback.to_owned()
    }
}

/// Build the JSON payload for `agent-delegate cos models`.
pub fn list_models_json(explicit_data_dir: Option<&Path>) -> Result<Value> {
    let data_dir = resolve_data_dir(explicit_data_dir)?;

    let live_client = match inspect_credentials(&data_dir) {
        CredentialStatus::Ready(creds) => Some(ControlClient::new(creds)),
        _ => None,
    };
    let catalog = load_catalog_prefer_live(live_client.as_ref(), true, &data_dir, PROBE_TIMEOUT)?;

    let now_ms = now_unix_ms()?;
    let freshness = evaluate_freshness(catalog.observed_at_ms, now_ms);
    let standard = first_standard_target(&catalog);
    let pro = first_pro_target(&catalog);
    let collisions = alias_collisions(&catalog);

    Ok(json!({
        "schema": "agent-delegate-cos-models/1",
        "source": catalog.source,
        "observed_at_ms": catalog.observed_at_ms,
        "age_hours": freshness.age_hours().map(|h| (h * 10.0).round() / 10.0),
        "fresh": freshness.is_fresh(),
        "freshness_limit_hours": MODEL_FRESHNESS.as_secs() / 3600,
        "standard_default": standard,
        "pro_default": pro,
        "alias_collisions": collisions,
        "models": catalog.models,
    }))
}

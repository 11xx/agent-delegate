//! Dynamic ChatGPT model-catalog loading and tier/effort selection policy for CoS.
//!
//! No model IDs or release rankings are hardcoded in source. The native picker's
//! observed order is read from CoS's live `/v1/models` endpoint or its persisted
//! `state/chat-models.json` catalog.

use super::http::{read_bounded_file, ControlClient};
use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use serde::Serialize;
use serde_json::Value;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Maximum acceptable age of an observed model catalog before requiring refresh.
pub const MODEL_FRESHNESS: Duration = Duration::from_secs(72 * 60 * 60);
/// Default reasoning effort for standard (non-Pro) model selection.
pub const STANDARD_EFFORT: &str = "xhigh";
/// Browser Pro-tier reasoning effort value used by CoS.
pub const PRO_EFFORT: &str = "pro";
/// Maximum size of local CoS JSON files (`config.json`, `state/chat-models.json`).
const MAX_LOCAL_JSON_BYTES: usize = 2 * 1024 * 1024;

/// Policy tier for selecting a ChatGPT model from CoS's observed catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CosTier {
    /// First non-Pro model offering Extra high reasoning.
    Standard,
    /// First observed Pro-tier model (requires explicit opt-in).
    Pro,
}

/// Caller-supplied model/tier preferences for `ask`, `delegate`, and `preflight`.
#[derive(Debug, Clone, Default)]
pub struct ModelSelection {
    pub tier: Option<CosTier>,
    pub allow_pro: bool,
    pub model: Option<String>,
    pub effort: Option<String>,
}

/// One model entry from CoS's observed ChatGPT picker catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogModel {
    pub id: String,
    pub label: String,
    pub efforts: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    pub is_pro: bool,
}

/// Where a model catalog snapshot was loaded from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogSource {
    LiveApi,
    LocalState,
}

/// Parsed CoS model catalog snapshot.
#[derive(Debug, Clone)]
pub struct ModelCatalog {
    pub source: CatalogSource,
    pub state: Option<String>,
    pub observed_at_ms: Option<u64>,
    pub models: Vec<CatalogModel>,
}

/// Freshness evaluation of a model catalog's `observedAt` timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogFreshness {
    Fresh { observed_at_ms: u64, age_ms: u64 },
    Stale { observed_at_ms: u64, age_ms: u64 },
    Future { observed_at_ms: u64 },
    MissingTimestamp,
}

impl CatalogFreshness {
    pub fn is_fresh(&self) -> bool {
        matches!(self, Self::Fresh { .. })
    }

    pub fn age_hours(&self) -> Option<f64> {
        match self {
            Self::Fresh { age_ms, .. } | Self::Stale { age_ms, .. } => {
                Some((*age_ms as f64) / 3_600_000.0)
            }
            Self::Future { .. } | Self::MissingTimestamp => None,
        }
    }

    pub fn require_fresh(&self) -> Result<()> {
        match self {
            Self::Fresh { .. } => Ok(()),
            Self::MissingTimestamp => bail!(
                "CoS has no timestamped model observation; click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models"
            ),
            Self::Future { .. } => bail!(
                "CoS's model observation is older than 72 hours or has a future timestamp; click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models before delegating"
            ),
            Self::Stale { age_ms, .. } => {
                let hours = (*age_ms as f64) / 3_600_000.0;
                bail!(
                    "CoS's model observation is older than 72 hours ({hours:.1}h old); click Refresh under Available ChatGPT models in CoS Settings → Agents & automation → Models before delegating"
                );
            }
        }
    }
}

/// Concrete model and reasoning effort chosen from the observed catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResolvedTarget {
    pub id: String,
    pub label: String,
    pub effort: String,
    pub is_pro: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing)]
    pub single_effort: bool,
    #[serde(skip_serializing)]
    pub aliases: Vec<String>,
}

/// A catalog entry whose ID collides with another entry's aliases in CoS's
/// `resolveChatModel` matcher (which rejects ambiguous IDs with `409 model_unknown`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AliasCollision {
    pub model_id: String,
    pub colliding_entries: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unambiguous_alternative: Option<String>,
}

/// Worker default settings read from CoS's `config.json`.
#[derive(Debug, Clone, Default)]
pub struct WorkerDefaults {
    pub enabled: bool,
    pub default_model: String,
    pub default_reasoning: String,
}

/// Current Unix epoch timestamp in milliseconds.
pub fn now_unix_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system time is before the Unix epoch")?
        .as_millis() as u64)
}

/// Read and parse a bounded local CoS JSON file.
pub fn read_local_json(path: &Path) -> Result<Value> {
    let bytes = read_bounded_file(path, MAX_LOCAL_JSON_BYTES)
        .with_context(|| format!("cannot read CoS settings at {}", path.display()))?;
    serde_json::from_slice(&bytes)
        .with_context(|| format!("invalid CoS JSON at {}", path.display()))
}

/// Whether a model ID or display label denotes a Pro-tier model.
pub fn is_pro_name(id: &str, label: &str) -> bool {
    [id, label].iter().any(|name| {
        name.split(|part: char| !part.is_ascii_alphanumeric())
            .any(|word| word.eq_ignore_ascii_case(PRO_EFFORT))
    })
}

/// Human-readable label matching CoS's reasoning dropdown.
pub fn effort_label(effort: &str) -> &'static str {
    match effort {
        "none" => "Instant",
        "minimal" => "Minimal",
        "low" => "Low",
        "medium" => "Medium",
        "high" => "High",
        "xhigh" => "Extra high",
        "max" => "Max",
        "ultra" => "Ultra",
        "pro" => "Pro",
        _ => "Custom",
    }
}

/// Parse a CoS model catalog JSON payload (from `GET /v1/models` or `state/chat-models.json`).
pub fn parse_catalog(value: &Value, source: CatalogSource) -> Result<ModelCatalog> {
    let state = value
        .get("state")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let observed_at_ms = value.get("observedAt").and_then(Value::as_u64);
    let raw_models = value
        .get("models")
        .and_then(Value::as_array)
        .context("CoS model catalog is missing its `models` array")?;
    let mut models = Vec::with_capacity(raw_models.len());
    for entry in raw_models {
        let Some(id) = entry.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some(label) = entry.get("label").and_then(Value::as_str) else {
            continue;
        };
        let Some(efforts_raw) = entry.get("efforts").and_then(Value::as_array) else {
            continue;
        };
        let efforts: Vec<String> = efforts_raw
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let aliases: Vec<String> = entry
            .get("aliases")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        models.push(CatalogModel {
            id: id.to_owned(),
            label: label.to_owned(),
            efforts,
            aliases,
            is_pro: is_pro_name(id, label),
        });
    }
    Ok(ModelCatalog {
        source,
        state,
        observed_at_ms,
        models,
    })
}

/// Load the persisted CoS model catalog from `<data-dir>/state/chat-models.json`.
pub fn load_local_catalog(data_dir: &Path) -> Result<ModelCatalog> {
    let value = read_local_json(&data_dir.join("state/chat-models.json")).context(
        "refresh Available ChatGPT models in CoS Settings → Agents & automation → Models",
    )?;
    parse_catalog(&value, CatalogSource::LocalState)
}

/// Merge `aliases` from `local` into `live` whenever both snapshots share the
/// same `observedAt` timestamp.
///
/// CoS's live `GET /v1/models` strips `aliases`, while `POST /v1/inputs` matches
/// both `id` and `aliases` and rejects any ambiguous ID with `409 model_unknown`.
pub fn merge_aliases_from_catalog(live: &mut ModelCatalog, local: &ModelCatalog) {
    if live.observed_at_ms.is_none() || live.observed_at_ms != local.observed_at_ms {
        return;
    }
    for model in &mut live.models {
        if let Some(local_entry) = local.models.iter().find(|entry| entry.id == model.id) {
            for alias in &local_entry.aliases {
                if !model.aliases.iter().any(|existing| existing == alias) {
                    model.aliases.push(alias.clone());
                }
            }
        }
    }
}

/// Merge `aliases` from `<data-dir>/state/chat-models.json` into a live catalog
/// snapshot when `observedAt` matches; gracefully skips if absent or mismatched.
pub fn merge_local_aliases(live: &mut ModelCatalog, data_dir: &Path) {
    if let Ok(local) = load_local_catalog(data_dir) {
        merge_aliases_from_catalog(live, &local);
    }
}

/// Load CoS's model catalog, preferring live `GET /v1/models` (with local alias
/// merging when `observedAt` matches) and falling back to local `state/chat-models.json`.
pub fn load_catalog_prefer_live(
    client: Option<&ControlClient>,
    has_models_route: bool,
    data_dir: &Path,
    timeout: Duration,
) -> Result<ModelCatalog> {
    if let (Some(client), true) = (client, has_models_route) {
        if let Ok(val) = client.get_json("/v1/models", timeout) {
            if let Ok(mut live) = parse_catalog(&val, CatalogSource::LiveApi) {
                if !live.models.is_empty() {
                    merge_local_aliases(&mut live, data_dir);
                    return Ok(live);
                }
            }
        }
    }
    load_local_catalog(data_dir)
}

/// Whether CoS's `resolveChatModel` matcher considers `id` ambiguous.
///
/// CoS matches `choice.id === value || choice.aliases?.includes(value)` and
/// returns `409 model_unknown` whenever more than one catalog entry matches.
pub fn is_ambiguous_in_cos(catalog: &ModelCatalog, id: &str) -> bool {
    catalog
        .models
        .iter()
        .filter(|entry| entry.id == id || entry.aliases.iter().any(|alias| alias == id))
        .count()
        > 1
}

/// Return all model IDs in `catalog` that collide with another entry's aliases
/// in CoS's `resolveChatModel` matcher.
pub fn alias_collisions(catalog: &ModelCatalog) -> Vec<AliasCollision> {
    let mut collisions = Vec::new();
    for model in &catalog.models {
        let matching: Vec<&CatalogModel> = catalog
            .models
            .iter()
            .filter(|entry| {
                entry.id == model.id || entry.aliases.iter().any(|alias| alias == &model.id)
            })
            .collect();
        if matching.len() > 1 {
            let colliding_entries = matching.iter().map(|entry| entry.id.clone()).collect();
            let unambiguous_alternative = matching
                .iter()
                .find(|entry| entry.id != model.id && !is_ambiguous_in_cos(catalog, &entry.id))
                .map(|entry| entry.id.clone());
            collisions.push(AliasCollision {
                model_id: model.id.clone(),
                colliding_entries,
                unambiguous_alternative,
            });
        }
    }
    collisions
}

/// Evaluate whether `observed_at_ms` is within [`MODEL_FRESHNESS`] of `now_ms`.
pub fn evaluate_freshness(observed_at_ms: Option<u64>, now_ms: u64) -> CatalogFreshness {
    let Some(observed_at_ms) = observed_at_ms else {
        return CatalogFreshness::MissingTimestamp;
    };
    if now_ms < observed_at_ms {
        return CatalogFreshness::Future { observed_at_ms };
    }
    let age_ms = now_ms - observed_at_ms;
    if age_ms > MODEL_FRESHNESS.as_millis() as u64 {
        CatalogFreshness::Stale {
            observed_at_ms,
            age_ms,
        }
    } else {
        CatalogFreshness::Fresh {
            observed_at_ms,
            age_ms,
        }
    }
}

/// First non-Pro model offering `xhigh` in observed picker order, preferring
/// entries whose ID is unambiguous in CoS's `resolveChatModel` matcher.
pub fn first_standard_target(catalog: &ModelCatalog) -> Option<ResolvedTarget> {
    let pick = |require_unambiguous: bool| {
        catalog.models.iter().find_map(|model| {
            let has_xhigh = model.efforts.iter().any(|e| e == STANDARD_EFFORT);
            let allowed = !require_unambiguous || !is_ambiguous_in_cos(catalog, &model.id);
            (!model.is_pro && has_xhigh && allowed).then(|| ResolvedTarget {
                id: model.id.clone(),
                label: model.label.clone(),
                effort: STANDARD_EFFORT.to_owned(),
                is_pro: false,
                note: None,
                single_effort: model.efforts.len() == 1,
                aliases: model.aliases.clone(),
            })
        })
    };
    pick(true).or_else(|| pick(false))
}

/// First Pro-tier model in observed picker order, preferring entries whose ID
/// is unambiguous in CoS's `resolveChatModel` matcher.
///
/// Prefers unambiguous Pro-named models, then unambiguous models offering the
/// `pro` reasoning tier, and only falls back to ambiguous entries if no
/// unambiguous Pro target exists in the catalog.
pub fn first_pro_target(catalog: &ModelCatalog) -> Option<ResolvedTarget> {
    let pick_pro_named = |require_unambiguous: bool| {
        catalog.models.iter().find_map(|model| {
            if !model.is_pro {
                return None;
            }
            if require_unambiguous && is_ambiguous_in_cos(catalog, &model.id) {
                return None;
            }
            let effort = preferred_pro_effort(model)?;
            Some(ResolvedTarget {
                id: model.id.clone(),
                label: model.label.clone(),
                effort: effort.to_owned(),
                is_pro: true,
                note: None,
                single_effort: model.efforts.len() == 1,
                aliases: model.aliases.clone(),
            })
        })
    };

    let pick_pro_effort = |require_unambiguous: bool| {
        catalog.models.iter().find_map(|model| {
            if require_unambiguous && is_ambiguous_in_cos(catalog, &model.id) {
                return None;
            }
            model
                .efforts
                .iter()
                .any(|e| e == PRO_EFFORT)
                .then(|| ResolvedTarget {
                    id: model.id.clone(),
                    label: model.label.clone(),
                    effort: PRO_EFFORT.to_owned(),
                    is_pro: true,
                    note: None,
                    single_effort: model.efforts.len() == 1,
                    aliases: model.aliases.clone(),
                })
        })
    };

    pick_pro_named(true)
        .or_else(|| pick_pro_effort(true))
        .or_else(|| pick_pro_named(false))
        .or_else(|| pick_pro_effort(false))
}

fn preferred_pro_effort(model: &CatalogModel) -> Option<&str> {
    if model.efforts.iter().any(|e| e == PRO_EFFORT) {
        Some(PRO_EFFORT)
    } else if model.efforts.iter().any(|e| e == STANDARD_EFFORT) {
        Some(STANDARD_EFFORT)
    } else if model.efforts.len() == 1 {
        Some(model.efforts[0].as_str())
    } else {
        None
    }
}

fn format_available_models(catalog: &ModelCatalog) -> String {
    if catalog.models.is_empty() {
        return "none".to_owned();
    }
    catalog
        .models
        .iter()
        .map(|m| format!("{} ({})", m.id, m.efforts.join(", ")))
        .collect::<Vec<_>>()
        .join("; ")
}

/// Find a model in `catalog` by ID, alias, or case-insensitive label.
pub fn find_model<'a>(catalog: &'a ModelCatalog, query: &str) -> Result<&'a CatalogModel> {
    let needle = query.trim();
    if needle.is_empty() {
        bail!("--model must not be empty");
    }
    if let Some(exact) = catalog.models.iter().find(|m| m.id == needle) {
        return Ok(exact);
    }
    let matches: Vec<&CatalogModel> = catalog
        .models
        .iter()
        .filter(|m| {
            m.id.eq_ignore_ascii_case(needle)
                || m.label.eq_ignore_ascii_case(needle)
                || m.aliases.iter().any(|a| a.eq_ignore_ascii_case(needle))
        })
        .collect();
    match matches.len() {
        1 => Ok(matches[0]),
        0 => bail!(
            "model {:?} is not in CoS's observed ChatGPT catalog (observed: {})",
            needle,
            format_available_models(catalog)
        ),
        _ => bail!(
            "model {:?} is ambiguous across CoS's observed ChatGPT catalog (observed: {})",
            needle,
            format_available_models(catalog)
        ),
    }
}

/// Resolve the exact model and reasoning effort to send for a per-request call (`cos ask`)
/// or to require when a specific tier/model is named on `cos delegate`.
pub fn resolve_target(
    catalog: &ModelCatalog,
    selection: &ModelSelection,
) -> Result<ResolvedTarget> {
    let pro_authorized = selection.allow_pro || selection.tier == Some(CosTier::Pro);

    if let Some(requested_model) = selection.model.as_deref() {
        let model = find_model(catalog, requested_model)?;
        let effort = match selection.effort.as_deref() {
            Some(requested_effort) => {
                let requested_effort = requested_effort.trim();
                if !model.efforts.iter().any(|e| e == requested_effort) {
                    bail!(
                        "model {} ({}) does not offer reasoning effort {:?} (offered: {})",
                        model.label,
                        model.id,
                        requested_effort,
                        model.efforts.join(", ")
                    );
                }
                requested_effort.to_owned()
            }
            None => {
                if model.is_pro || selection.tier == Some(CosTier::Pro) {
                    preferred_pro_effort(model)
                        .with_context(|| {
                            format!(
                                "model {} ({}) requires --effort (offered: {})",
                                model.label,
                                model.id,
                                model.efforts.join(", ")
                            )
                        })?
                        .to_owned()
                } else if model.efforts.iter().any(|e| e == STANDARD_EFFORT) {
                    STANDARD_EFFORT.to_owned()
                } else if model.efforts.len() == 1 {
                    model.efforts[0].clone()
                } else {
                    bail!(
                        "model {} ({}) does not offer {}; specify --effort (offered: {})",
                        model.label,
                        model.id,
                        STANDARD_EFFORT,
                        model.efforts.join(", ")
                    );
                }
            }
        };

        let target_is_pro = model.is_pro || effort == PRO_EFFORT;
        if target_is_pro && selection.tier == Some(CosTier::Standard) {
            bail!(
                "--tier standard conflicts with Pro selection {} ({}) at {}",
                model.label,
                model.id,
                effort
            );
        }
        if target_is_pro && !pro_authorized {
            bail!(
                "Pro-tier selection {} ({}) at {} requires explicit --allow-pro or --tier pro",
                model.label,
                model.id,
                effort
            );
        }
        if !target_is_pro && selection.tier == Some(CosTier::Pro) {
            bail!(
                "--tier pro conflicts with non-Pro selection {} ({}) at {}",
                model.label,
                model.id,
                effort
            );
        }

        if is_ambiguous_in_cos(catalog, &model.id) {
            let colliding_alt = catalog.models.iter().find(|entry| {
                entry.id != model.id
                    && entry.aliases.iter().any(|alias| alias == &model.id)
                    && !is_ambiguous_in_cos(catalog, &entry.id)
            });
            if let Some(alt) = colliding_alt {
                if alt.efforts.iter().any(|e| e == &effort) {
                    return Ok(ResolvedTarget {
                        id: alt.id.clone(),
                        label: alt.label.clone(),
                        effort: effort.clone(),
                        is_pro: target_is_pro || alt.is_pro,
                        note: Some(format!(
                            "model {:?} collides with {} ({})'s aliases in CoS (which rejects it with 409 model_unknown); resolved to unambiguous {} ({}) at {}",
                            model.id, alt.label, alt.id, alt.label, alt.id, effort
                        )),
                        single_effort: alt.efforts.len() == 1,
                        aliases: alt.aliases.clone(),
                    });
                }
                bail!(
                    "model {:?} collides with {} ({})'s aliases in CoS and is rejected by POST /v1/inputs with 409 model_unknown; use --model {} with one of its offered efforts ({})",
                    model.id,
                    alt.label,
                    alt.id,
                    alt.id,
                    alt.efforts.join(", ")
                );
            }
            bail!(
                "model {:?} matches multiple entries in CoS's catalog and is rejected by POST /v1/inputs with 409 model_unknown; choose an unambiguous model ID (observed: {})",
                model.id,
                format_available_models(catalog)
            );
        }

        return Ok(ResolvedTarget {
            id: model.id.clone(),
            label: model.label.clone(),
            effort,
            is_pro: target_is_pro,
            note: None,
            single_effort: model.efforts.len() == 1,
            aliases: model.aliases.clone(),
        });
    }

    if selection.effort.as_deref() == Some(PRO_EFFORT) && !pro_authorized {
        bail!("Pro reasoning effort requires explicit --allow-pro or --tier pro");
    }

    let want_pro = match selection.tier {
        Some(CosTier::Pro) => true,
        Some(CosTier::Standard) => false,
        None => selection.allow_pro,
    };

    if want_pro {
        let mut target = first_pro_target(catalog).context(
            "the observed ChatGPT picker has no Pro-tier model; refresh models or use --tier standard",
        )?;
        if let Some(requested_effort) = selection.effort.as_deref() {
            let model = find_model(catalog, &target.id)?;
            if !model.efforts.iter().any(|e| e == requested_effort) {
                bail!(
                    "Pro model {} ({}) does not offer reasoning effort {:?} (offered: {})",
                    model.label,
                    model.id,
                    requested_effort,
                    model.efforts.join(", ")
                );
            }
            target.effort = requested_effort.to_owned();
        }
        return Ok(target);
    }

    let mut target = first_standard_target(catalog).context(
        "the observed ChatGPT picker has no non-Pro model offering xhigh; refresh models or use another delegation backend",
    )?;
    if let Some(requested_effort) = selection.effort.as_deref() {
        let model = find_model(catalog, &target.id)?;
        if !model.efforts.iter().any(|e| e == requested_effort) {
            bail!(
                "model {} ({}) does not offer reasoning effort {:?} (offered: {})",
                model.label,
                model.id,
                requested_effort,
                model.efforts.join(", ")
            );
        }
        if requested_effort == PRO_EFFORT {
            if selection.tier == Some(CosTier::Standard) {
                bail!("--tier standard conflicts with Pro reasoning effort");
            }
            if !pro_authorized {
                bail!("Pro reasoning effort requires explicit --allow-pro or --tier pro");
            }
            target.is_pro = true;
        }
        target.effort = requested_effort.to_owned();
    }
    Ok(target)
}

/// Read `multiAgent` defaults from CoS's `config.json`.
pub fn read_worker_defaults(config: &Value) -> Result<WorkerDefaults> {
    let worker = config
        .get("multiAgent")
        .context("CoS multi-agent settings are unavailable")?;
    Ok(WorkerDefaults {
        enabled: worker
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        default_model: worker
            .get("defaultModel")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        default_reasoning: worker
            .get("defaultReasoning")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
    })
}

fn worker_matches_target(defaults: &WorkerDefaults, target: &ResolvedTarget) -> bool {
    let model_ok = defaults.default_model == target.id
        || target
            .aliases
            .iter()
            .any(|alias| alias == &defaults.default_model);
    if !model_ok {
        return false;
    }
    defaults.default_reasoning == target.effort
        || (target.single_effort && defaults.default_reasoning.is_empty())
}

/// Check CoS's global `multiAgent` worker defaults against the requested policy.
///
/// CoS's worker spawn API (`/v1/workers/{ownerId}/spawn`) cannot override model
/// or effort per task, so `delegate` verifies CoS's saved worker defaults before
/// forwarding to `cos-bridge`.
pub fn check_worker_policy(
    catalog: &ModelCatalog,
    defaults: &WorkerDefaults,
    selection: &ModelSelection,
) -> Result<ResolvedTarget> {
    let current_model = if defaults.default_model.is_empty() {
        "Automatic"
    } else {
        defaults.default_model.as_str()
    };
    let current_effort = if defaults.default_reasoning.is_empty() {
        "Automatic"
    } else {
        defaults.default_reasoning.as_str()
    };

    // `--allow-pro` alone (without `--tier` or `--model`) permits either the
    // observed standard target or the observed Pro target currently configured in CoS.
    if selection.allow_pro
        && selection.tier.is_none()
        && selection.model.is_none()
        && selection.effort.is_none()
    {
        let standard = first_standard_target(catalog);
        let pro = first_pro_target(catalog);
        if let Some(target) = pro
            .as_ref()
            .filter(|target| worker_matches_target(defaults, target))
        {
            return Ok(target.clone());
        }
        if let Some(target) = standard
            .as_ref()
            .filter(|target| worker_matches_target(defaults, target))
        {
            return Ok(target.clone());
        }
        let mut options = Vec::new();
        if let Some(s) = &standard {
            options.push(format!("{} ({}) at {}", s.label, s.id, s.effort));
        }
        if let Some(p) = &pro {
            options.push(format!("{} ({}) at {}", p.label, p.id, p.effort));
        }
        let expected_desc = if options.is_empty() {
            "an observed model and reasoning effort".to_owned()
        } else {
            options.join(" or ")
        };
        bail!(
            "CoS worker defaults do not match an observed standard or Pro target ({expected_desc}); CoS worker model is {current_model} and reasoning is {current_effort}. In CoS Settings → Agents & automation → Models, select one of those Default sub-agent model/reasoning choices and retry, or use `agent-delegate cos ask` for a single-shot prompt with per-request model selection. No worker was created. The local worker API cannot choose a model per task."
        );
    }

    let expected = resolve_target(catalog, selection)?;
    if worker_matches_target(defaults, &expected) {
        return Ok(expected);
    }

    let configured_is_pro = !defaults.default_model.is_empty()
        && (is_pro_name(&defaults.default_model, &defaults.default_model)
            || defaults.default_reasoning == PRO_EFFORT
            || catalog
                .models
                .iter()
                .find(|m| {
                    m.id == defaults.default_model
                        || m.aliases.iter().any(|a| a == &defaults.default_model)
                })
                .is_some_and(|m| m.is_pro));

    let pro_hint = if configured_is_pro && !selection.allow_pro && selection.tier.is_none() {
        " Pass --allow-pro or --tier pro to allow Pro-tier workers, or use `agent-delegate cos ask` for a single-shot prompt with per-request model selection."
    } else {
        " Alternatively, use `agent-delegate cos ask` for a single-shot prompt with per-request model selection without changing CoS worker defaults."
    };

    let policy_name = if expected.is_pro {
        "the requested Pro-tier policy"
    } else if selection.model.is_some() || selection.effort.is_some() {
        "the requested model/effort policy"
    } else {
        "the latest non-Pro xhigh policy"
    };

    bail!(
        "CoS worker defaults do not meet {policy_name}. The current model picker prefers {} ({}) at {}; CoS worker model is {current_model} and reasoning is {current_effort}. In CoS Settings → Agents & automation → Models, select that observed Default sub-agent model and {} reasoning, then retry.{pro_hint} No worker was created. The local worker API cannot choose a model per task.",
        expected.label,
        expected.id,
        expected.effort,
        effort_label(&expected.effort),
    );
}

/// Full local worker-policy gate executed before `cos delegate` invokes `cos-bridge`.
pub fn check_worker_model_policy(
    directory: &Path,
    now_ms: u64,
    selection: &ModelSelection,
) -> Result<ResolvedTarget> {
    let catalog = load_local_catalog(directory)?;
    evaluate_freshness(catalog.observed_at_ms, now_ms).require_fresh()?;
    let settings = read_local_json(&directory.join("config.json"))?;
    let defaults = read_worker_defaults(&settings)?;
    check_worker_policy(&catalog, &defaults, selection)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_catalog() -> ModelCatalog {
        parse_catalog(
            &serde_json::json!({
                "observedAt": 1_000_000u64,
                "models": [
                    {"id":"future-pro","label":"Future Pro","efforts":["pro"]},
                    {"id":"future","label":"Future","efforts":["high","xhigh"]},
                    {"id":"old","label":"Old","efforts":["xhigh","pro"]}
                ]
            }),
            CatalogSource::LocalState,
        )
        .unwrap()
    }

    #[test]
    fn selects_first_non_pro_xhigh_model_in_observed_order() {
        let catalog = sample_catalog();
        let target = first_standard_target(&catalog).unwrap();
        assert_eq!(target.id, "future");
        assert_eq!(target.label, "Future");
        assert_eq!(target.effort, "xhigh");
        assert!(!target.is_pro);
    }

    #[test]
    fn selects_first_pro_model_with_pro_effort() {
        let catalog = sample_catalog();
        let target = first_pro_target(&catalog).unwrap();
        assert_eq!(target.id, "future-pro");
        assert_eq!(target.effort, "pro");
        assert!(target.is_pro);
        assert!(target.single_effort);
    }

    #[test]
    fn explicit_pro_model_requires_opt_in() {
        let catalog = sample_catalog();
        let denied = resolve_target(
            &catalog,
            &ModelSelection {
                model: Some("future-pro".into()),
                ..Default::default()
            },
        );
        assert!(denied.is_err());
        assert!(denied.unwrap_err().to_string().contains("--allow-pro"));

        let allowed = resolve_target(
            &catalog,
            &ModelSelection {
                model: Some("future-pro".into()),
                allow_pro: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(allowed.id, "future-pro");
        assert_eq!(allowed.effort, "pro");
    }

    #[test]
    fn single_effort_pro_worker_accepts_explicit_or_empty_reasoning() {
        let catalog = sample_catalog();
        let sel = ModelSelection {
            tier: Some(CosTier::Pro),
            ..Default::default()
        };
        assert!(check_worker_policy(
            &catalog,
            &WorkerDefaults {
                enabled: true,
                default_model: "future-pro".into(),
                default_reasoning: "pro".into(),
            },
            &sel
        )
        .is_ok());
        assert!(check_worker_policy(
            &catalog,
            &WorkerDefaults {
                enabled: true,
                default_model: "future-pro".into(),
                default_reasoning: String::new(),
            },
            &sel
        )
        .is_ok());
    }

    #[test]
    fn alias_collision_skips_ambiguous_pro_entry_and_merges_local_aliases() {
        let mut live = parse_catalog(
            &serde_json::json!({
                "observedAt": 2_000_000u64,
                "models": [
                    {"id":"alpha-pro","label":"Alpha","efforts":["pro"]},
                    {"id":"alpha","label":"Alpha","efforts":["none","medium","high","xhigh","pro"]}
                ]
            }),
            CatalogSource::LiveApi,
        )
        .unwrap();
        let local = parse_catalog(
            &serde_json::json!({
                "observedAt": 2_000_000u64,
                "models": [
                    {"id":"alpha-pro","label":"Alpha","efforts":["pro"],"aliases":["alpha-pro"]},
                    {"id":"alpha","label":"Alpha","efforts":["none","medium","high","xhigh","pro"],"aliases":["alpha-instant","alpha-pro"]}
                ]
            }),
            CatalogSource::LocalState,
        )
        .unwrap();

        merge_aliases_from_catalog(&mut live, &local);
        assert!(is_ambiguous_in_cos(&live, "alpha-pro"));
        assert!(!is_ambiguous_in_cos(&live, "alpha"));

        let collisions = alias_collisions(&live);
        assert_eq!(collisions.len(), 1);
        assert_eq!(collisions[0].model_id, "alpha-pro");
        assert_eq!(
            collisions[0].unambiguous_alternative.as_deref(),
            Some("alpha")
        );

        let pro = first_pro_target(&live).unwrap();
        assert_eq!(pro.id, "alpha");
        assert_eq!(pro.effort, "pro");
        assert!(pro.is_pro);

        // Explicit --model alpha-pro with --allow-pro resolves cleanly to unambiguous `alpha` with a note.
        let explicit = resolve_target(
            &live,
            &ModelSelection {
                model: Some("alpha-pro".into()),
                allow_pro: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(explicit.id, "alpha");
        assert_eq!(explicit.effort, "pro");
        assert!(explicit.is_pro);
        assert!(explicit
            .note
            .as_deref()
            .is_some_and(|n| n.contains("409 model_unknown")));

        // Mismatched observedAt skips alias merge.
        let mut stale_live = parse_catalog(
            &serde_json::json!({
                "observedAt": 9_999_999u64,
                "models": [
                    {"id":"alpha-pro","label":"Alpha","efforts":["pro"]},
                    {"id":"alpha","label":"Alpha","efforts":["xhigh","pro"]}
                ]
            }),
            CatalogSource::LiveApi,
        )
        .unwrap();
        merge_aliases_from_catalog(&mut stale_live, &local);
        assert!(!is_ambiguous_in_cos(&stale_live, "alpha-pro"));
    }
}

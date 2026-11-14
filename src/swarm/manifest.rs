use super::resources::ResourceLimits;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub const SCHEMA: &str = "agent-delegate-swarm/1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub schema: String,
    pub id: String,
    #[serde(default)]
    pub guards: ResourceLimits,
    pub lanes: Vec<Lane>,
    #[serde(default)]
    pub quota_burn: bool,
    #[serde(default)]
    pub max_launches: Option<u64>,
    #[serde(default)]
    pub allowance: Option<AllowancePolicy>,
    #[serde(default = "retry_backoff")]
    pub capacity_backoff_seconds: Vec<u64>,
    #[serde(default = "warm_horizon")]
    pub warm_seconds: u64,
}

fn retry_backoff() -> Vec<u64> {
    vec![120, 240, 480]
}
fn warm_horizon() -> u64 {
    3600
}
fn memory_max() -> String {
    "6G".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lane {
    pub id: String,
    pub repo: PathBuf,
    pub brief: PathBuf,
    pub profile: String,
    pub backend: String,
    pub subject: ArcSubject,
    #[serde(default)]
    pub items: Vec<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub builds: bool,
    #[serde(default = "memory_max")]
    pub memory_max: String,
    #[serde(default)]
    pub variant: Option<String>,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub directed: Option<DirectedRoute>,
    #[serde(default)]
    pub allow_experimental: bool,
    #[serde(default)]
    pub allow_cross_pool: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArcSubject {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectedRoute {
    pub model: String,
    pub effort: String,
    pub provider: String,
    pub reason: String,
    #[serde(default)]
    pub operator_named: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowancePolicy {
    /// An argv that returns {"used_percent": number}; it performs no dispatch.
    pub probe: Vec<String>,
    pub stop_percent: f64,
    #[serde(default)]
    pub reserve_percent: f64,
}

/// The route a lane was validated with. An unrouted lane's leaves out each
/// value the backend's default supplies, and its routing version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrozenRoute {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub effort: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub route_version: String,
}

impl From<&crate::Route> for FrozenRoute {
    fn from(route: &crate::Route) -> Self {
        Self {
            model: route.model.clone(),
            effort: route.effort.clone(),
            provider: route.provider.clone(),
            route_version: route.route_version.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidatedManifest {
    pub manifest: Manifest,
    pub routes: BTreeMap<String, FrozenRoute>,
}

pub fn load_and_validate(path: &Path) -> Result<ValidatedManifest> {
    let path = std::fs::canonicalize(path)
        .with_context(|| format!("locate manifest {}", path.display()))?;
    let mut manifest: Manifest = serde_json::from_slice(&std::fs::read(&path)?)
        .with_context(|| format!("read manifest {}", path.display()))?;
    let base = path.parent().context("manifest has no directory")?;
    normalize_repository_caps(&mut manifest.guards, base)?;
    for lane in &mut manifest.lanes {
        lane.repo = std::fs::canonicalize(base.join(&lane.repo))
            .with_context(|| format!("lane {} repository", lane.id))?;
        lane.brief = std::fs::canonicalize(base.join(&lane.brief))
            .with_context(|| format!("lane {} brief", lane.id))?;
    }
    validate_structure(&manifest)?;
    let mut routes = BTreeMap::new();
    for lane in &manifest.lanes {
        let route = resolve_lane(lane).with_context(|| format!("lane {} route", lane.id))?;
        routes.insert(lane.id.clone(), FrozenRoute::from(&route));
    }
    Ok(ValidatedManifest { manifest, routes })
}

/// A lane's route: resolved or validated through routing, or, unrouted, the
/// lane's named values as given, its variant refused.
pub fn resolve_lane(lane: &Lane) -> Result<crate::Route> {
    if let crate::Routing::Unrouted(cause) = crate::routing()? {
        if let Some(variant) = &lane.variant {
            bail!(
                "refused: variant {variant:?} names a route agent-routing resolves, and this lane is unrouted ({}); name a directed model instead",
                cause.describe()
            );
        }
        let directed = lane.directed.as_ref();
        return crate::unrouted_route(
            crate::UnroutedRequest {
                profile: lane.profile.clone(),
                backend: lane.backend.clone(),
                model: directed.map(|directed| directed.model.clone()),
                effort: directed.map(|directed| directed.effort.clone()),
                provider: directed.map(|directed| directed.provider.clone()),
                reason: directed.map(|directed| directed.reason.clone()),
                author: lane.author.clone(),
            },
            cause,
        );
    }
    if let Some(directed) = &lane.directed {
        crate::validate_selection(
            &crate::DirectedRequest {
                profile: lane.profile.clone(),
                backend: lane.backend.clone(),
                model: directed.model.clone(),
                effort: directed.effort.clone(),
                provider: directed.provider.clone(),
                reason: directed.reason.clone(),
                allow_experimental: lane.allow_experimental,
                allow_cross_pool: lane.allow_cross_pool,
                operator_named: directed.operator_named,
            },
            &[],
        )
    } else {
        let mut request = crate::RouteRequest::new(&lane.profile, &lane.backend);
        request.author = lane.author.clone();
        request.variant = lane.variant.clone();
        request.allow_experimental = lane.allow_experimental;
        request.allow_cross_pool = lane.allow_cross_pool;
        crate::resolve_route(&request)
    }
}

pub fn validate_structure(manifest: &Manifest) -> Result<()> {
    if manifest.schema != SCHEMA {
        bail!(
            "unsupported swarm schema {:?}; expected {SCHEMA}",
            manifest.schema
        );
    }
    manifest.guards.validate()?;
    crate::admission::validate_swarm(&manifest.guards)?;
    component(&manifest.id)?;
    if manifest.lanes.is_empty() {
        bail!("a swarm needs at least one lane");
    }
    if manifest.guards.max_running == 0 {
        bail!("max_running must be positive");
    }
    if manifest.guards.build_slots == 0 || manifest.guards.build_jobs == 0 {
        bail!("build_slots and build_jobs must be positive");
    }
    if manifest.max_launches == Some(0) {
        bail!("max_launches must be positive");
    }
    if manifest.warm_seconds == 0 || manifest.warm_seconds > 86_400 {
        bail!("warm_seconds must be between 1 and 86400");
    }
    if manifest.capacity_backoff_seconds.len() > 3
        || manifest.capacity_backoff_seconds.contains(&0)
        || manifest
            .capacity_backoff_seconds
            .iter()
            .try_fold(0u64, |sum, delay| sum.checked_add(*delay))
            .is_none_or(|sum| sum >= manifest.warm_seconds)
    {
        bail!("capacity retries need at most three positive delays within warm_seconds");
    }
    if let Some(allowance) = &manifest.allowance {
        if allowance.probe.is_empty()
            || allowance.probe.iter().any(String::is_empty)
            || !allowance.stop_percent.is_finite()
            || !(0.0..=100.0).contains(&allowance.stop_percent)
            || allowance.stop_percent == 0.0
            || !allowance.reserve_percent.is_finite()
            || !(0.0..100.0).contains(&allowance.reserve_percent)
        {
            bail!("allowance needs a probe argv, stop_percent in (0,100], and reserve_percent in [0,100)");
        }
    }
    let mut ids = BTreeSet::new();
    let mut owners = BTreeMap::new();
    for lane in &manifest.lanes {
        component(&lane.id)?;
        if !ids.insert(lane.id.as_str()) {
            bail!("duplicate lane id {:?}", lane.id);
        }
        if !lane.repo.is_dir() {
            bail!("lane {} repository is not a directory", lane.id);
        }
        if !lane.brief.is_file() {
            bail!("lane {} brief is not a regular file", lane.id);
        }
        if lane.profile.trim().is_empty() || lane.backend.trim().is_empty() {
            bail!("lane {} needs a profile and backend", lane.id);
        }
        if lane.subject.change.is_some() == lane.subject.journal.is_some() {
            bail!(
                "lane {} needs exactly one Arc subject: change or journal",
                lane.id
            );
        }
        if lane
            .subject
            .change
            .iter()
            .chain(lane.subject.journal.iter())
            .any(|s| s.trim().is_empty())
        {
            bail!("lane {} has an empty Arc subject", lane.id);
        }
        if crate::memory::parse_size(&lane.memory_max)
            .with_context(|| format!("lane {} memory_max", lane.id))?
            == 0
        {
            bail!("lane {} memory_max must be positive", lane.id);
        }
        if lane.directed.is_some() && (lane.variant.is_some() || lane.author.is_some()) {
            bail!(
                "lane {} directed route cannot carry variant or author",
                lane.id
            );
        }
        for item in lane.items.iter().chain(lane.subject.journal.iter()) {
            if item.trim().is_empty() {
                bail!("lane {} has an empty item identity", lane.id);
            }
            let key = (lane.repo.clone(), item.as_str());
            if let Some(previous) = owners.insert(key, lane.id.as_str()) {
                if previous != lane.id {
                    bail!("item {item:?} belongs to both {previous} and {}", lane.id);
                }
            }
        }
    }
    for lane in &manifest.lanes {
        let mut distinct = BTreeSet::new();
        for dependency in &lane.depends_on {
            if !ids.contains(dependency.as_str()) {
                bail!("lane {} depends on unknown lane {dependency}", lane.id);
            }
            if !distinct.insert(dependency) {
                bail!("lane {} repeats dependency {dependency}", lane.id);
            }
        }
    }
    let mut finished = BTreeSet::new();
    loop {
        let before = finished.len();
        for lane in &manifest.lanes {
            if lane
                .depends_on
                .iter()
                .all(|id| finished.contains(id.as_str()))
            {
                finished.insert(lane.id.as_str());
            }
        }
        if finished.len() == manifest.lanes.len() {
            break;
        }
        if finished.len() == before {
            bail!("swarm dependencies contain a cycle");
        }
    }
    Ok(())
}

pub fn normalize_repository_caps(limits: &mut ResourceLimits, base: &Path) -> Result<()> {
    let mut normalized = BTreeMap::new();
    for (repository, cap) in &limits.per_repository {
        let canonical = std::fs::canonicalize(base.join(repository))
            .with_context(|| format!("repository cap {repository:?}"))?;
        let canonical = canonical.display().to_string();
        if normalized.insert(canonical.clone(), *cap).is_some() {
            bail!("repository cap aliases name the same repository {canonical:?}");
        }
    }
    limits.per_repository = normalized;
    Ok(())
}

pub fn component(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 96
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        bail!("swarm and lane ids must be 1 to 96 ASCII letters, digits, - or _: {value:?}");
    }
    Ok(())
}

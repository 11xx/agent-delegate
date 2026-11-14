//! The route catalog: the routes `agent-routing routes --json` allows, as the
//! values of the front's `model` select.
//!
//! A value is `<backend>/<profile>` or `<backend>/<profile>:<variant>`. Only
//! routes on a backend this build launches are offered, and a route whose
//! model and effort routing also lists as prohibited is dropped.
//!
//! The parsed list is cached in
//! `${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/acp/routes.json` under the
//! `route_version` it came from. A session reads the cache without calling
//! routing; the cache is refreshed from routing when it is missing,
//! unreadable or a day old, and when a prompt's route resolution reports a
//! `route_version` other than the cached one. A cache that cannot be
//! refreshed still serves; with no cache and no routing, the catalog fails
//! with the cause.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::str::FromStr;
use std::thread;
use std::time::{Duration, Instant};

pub const ROUTES_SCHEMA: &str = "agent-routing-routes/1";
const CACHE_SCHEMA: &str = "agent-delegate-acp-routes/1";
/// The age at which a cached catalog is read from routing again.
const CACHE_MAX_AGE_HOURS: i64 = 24;
/// How long a `routes` call may take before the catalog gives up on it.
const ROUTING_TIMEOUT: Duration = Duration::from_secs(10);

/// One route as `agent-routing routes --json` lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRoute {
    pub profile: String,
    #[serde(default)]
    pub variant: Option<String>,
    pub backend: String,
    pub provider: String,
    pub model: String,
    pub effort: String,
    #[serde(default)]
    pub stability: String,
    #[serde(default)]
    pub default: bool,
}

impl CatalogRoute {
    pub fn id(&self) -> RouteId {
        RouteId {
            backend: self.backend.clone(),
            profile: self.profile.clone(),
            variant: self.variant.clone(),
        }
    }

    /// The option's readable name: profile, variant, model and effort.
    pub fn name(&self) -> String {
        let variant = self
            .variant
            .as_deref()
            .map(|variant| format!(":{variant}"))
            .unwrap_or_default();
        format!(
            "{}{variant} — {} ({})",
            self.profile, self.model, self.effort
        )
    }

    fn description(&self) -> String {
        let mut description = format!("{} backend, {}", self.backend, self.provider);
        if !self.stability.is_empty() && self.stability != "stable" {
            description.push_str(&format!(", {}", self.stability));
        }
        description
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Prohibited {
    model: String,
    effort: String,
}

#[derive(Debug, Deserialize)]
struct RoutesDocument {
    schema: String,
    route_version: String,
    routes: Vec<CatalogRoute>,
    #[serde(default)]
    prohibited: Vec<Prohibited>,
}

/// The route a `model` value names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteId {
    pub backend: String,
    pub profile: String,
    pub variant: Option<String>,
}

impl RouteId {
    pub fn parse(value: &str) -> Option<Self> {
        let (backend, rest) = value.split_once('/')?;
        let (profile, variant) = match rest.split_once(':') {
            Some((profile, variant)) => (profile, Some(variant.to_owned())),
            None => (rest, None),
        };
        (!backend.is_empty()
            && !profile.is_empty()
            && variant.as_deref().is_none_or(|variant| !variant.is_empty()))
        .then(|| Self {
            backend: backend.to_owned(),
            profile: profile.to_owned(),
            variant,
        })
    }
}

impl std::fmt::Display for RouteId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}/{}", self.backend, self.profile)?;
        if let Some(variant) = &self.variant {
            write!(formatter, ":{variant}")?;
        }
        Ok(())
    }
}

/// The launchable routes of one routing version, in routing's order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub route_version: String,
    pub routes: Vec<CatalogRoute>,
}

impl Catalog {
    /// Read `agent-routing routes --json` output and keep the routes this
    /// build can launch.
    pub fn from_routes_json(text: &str) -> Result<Self> {
        let document: RoutesDocument =
            serde_json::from_str(text).context("parse agent-routing routes output")?;
        if document.schema != ROUTES_SCHEMA {
            bail!(
                "agent-routing routes answered schema {:?}, expected {ROUTES_SCHEMA:?}",
                document.schema
            );
        }
        let mut routes: Vec<CatalogRoute> = Vec::new();
        for route in document.routes {
            let launchable = crate::Backend::from_str(&route.backend).is_ok();
            let prohibited = document
                .prohibited
                .iter()
                .any(|tier| tier.model == route.model && tier.effort == route.effort);
            let duplicate = routes.iter().any(|kept| kept.id() == route.id());
            if launchable && !prohibited && !duplicate {
                routes.push(route);
            }
        }
        Ok(Self {
            route_version: document.route_version,
            routes,
        })
    }

    pub fn contains(&self, value: &str) -> bool {
        self.routes
            .iter()
            .any(|route| route.id().to_string() == value)
    }

    /// The `configOptions` list: the `model` select, its current value the
    /// session's selection or `""` when there is none. A value outside the
    /// options leaves a client showing no current model and sending its own
    /// choice before the first prompt.
    pub fn config_options(&self, selected: Option<&str>) -> Value {
        let options: Vec<Value> = self
            .routes
            .iter()
            .map(|route| {
                json!({"value": route.id().to_string(), "name": route.name(),
                       "description": route.description()})
            })
            .collect();
        json!([{
            "id": "model", "name": "Model", "category": "model", "type": "select",
            "currentValue": selected.unwrap_or(""), "options": options,
        }])
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct CacheFile {
    schema: String,
    fetched_at: DateTime<Utc>,
    catalog: Catalog,
}

/// Where the catalog comes from: a routing program and a cache file.
#[derive(Debug, Clone)]
pub struct CatalogSource {
    program: OsString,
    cache: Option<PathBuf>,
}

impl CatalogSource {
    pub fn new(program: impl Into<OsString>, cache: Option<PathBuf>) -> Self {
        Self {
            program: program.into(),
            cache,
        }
    }

    /// `agent-routing` on `PATH`, cached in the user's cache directory.
    pub fn from_env() -> Self {
        Self::new("agent-routing", default_cache_path())
    }

    /// The catalog a new or loaded session offers.
    pub fn load(&self) -> Result<Catalog> {
        let cached = self.read_cache();
        if let Some(cache) = &cached {
            let age = Utc::now() - cache.fetched_at;
            if age >= ChronoDuration::zero() && age < ChronoDuration::hours(CACHE_MAX_AGE_HOURS) {
                return Ok(cache.catalog.clone());
            }
        }
        match self.fetch() {
            Ok(catalog) => Ok(catalog),
            Err(error) => match cached {
                Some(cache) => {
                    eprintln!("agent-delegate acp: serving the cached route catalog: {error:#}");
                    Ok(cache.catalog)
                }
                None => Err(error),
            },
        }
    }

    /// Read the catalog from routing again when the cache holds another
    /// `route_version` than `current`.
    pub fn refresh_unless(&self, current: &str) -> Result<()> {
        if self
            .read_cache()
            .is_some_and(|cache| cache.catalog.route_version == current)
        {
            return Ok(());
        }
        self.fetch().map(|_| ())
    }

    fn read_cache(&self) -> Option<CacheFile> {
        let bytes = crate::state_file::read(self.cache.as_deref()?).ok()?;
        serde_json::from_slice::<CacheFile>(&bytes)
            .ok()
            .filter(|cache| cache.schema == CACHE_SCHEMA)
    }

    fn fetch(&self) -> Result<Catalog> {
        let stdout = run_bounded(&self.program, &["routes", "--json"])?;
        let catalog = Catalog::from_routes_json(&stdout)?;
        if let Some(path) = &self.cache {
            let cache = CacheFile {
                schema: CACHE_SCHEMA.to_owned(),
                fetched_at: Utc::now(),
                catalog: catalog.clone(),
            };
            if let Err(error) = write_cache(path, &cache) {
                eprintln!("agent-delegate acp: route catalog cache not written: {error:#}");
            }
        }
        Ok(catalog)
    }
}

fn write_cache(path: &Path, cache: &CacheFile) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    crate::store::write_json_atomic(path, cache)
}

/// `${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/acp/routes.json`.
fn default_cache_path() -> Option<PathBuf> {
    let cache = match std::env::var_os("XDG_CACHE_HOME") {
        Some(value) if Path::new(&value).is_absolute() => PathBuf::from(value),
        _ => PathBuf::from(std::env::var_os("HOME")?).join(".cache"),
    };
    Some(cache.join("agent-delegate/acp/routes.json"))
}

/// Run `program args`, answering its stdout, or the cause it failed.
fn run_bounded(program: &OsString, args: &[&str]) -> Result<String> {
    let name = Path::new(program).display().to_string();
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("run {name} {}", args.join(" ")))?;
    let deadline = Instant::now() + ROUTING_TIMEOUT;
    while child.try_wait()?.is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!(
                "{name} {} did not answer within {}s",
                args.join(" "),
                ROUTING_TIMEOUT.as_secs()
            );
        }
        thread::sleep(Duration::from_millis(5));
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        if detail.is_empty() {
            bail!("{name} {} failed with {}", args.join(" "), output.status);
        }
        bail!(
            "{name} {} failed with {}: {detail}",
            args.join(" "),
            output.status
        );
    }
    String::from_utf8(output.stdout).with_context(|| format!("{name} answered non-UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUTES: &str = r#"{"schema":"agent-routing-routes/1","route_version":"v1",
      "routes":[
        {"profile":"implement","variant":null,"backend":"claude","provider":"lab-a","model":"model-a","effort":"high","stability":"stable","default":true},
        {"profile":"implement","variant":"deep","backend":"codex","provider":"lab-b","model":"model-b","effort":"xhigh","stability":"experimental","default":false},
        {"profile":"explore","variant":null,"backend":"elsewhere","provider":"lab-c","model":"model-c","effort":"low","stability":"stable","default":true},
        {"profile":"review","variant":null,"backend":"pi","provider":"lab-d","model":"model-d","effort":"max","stability":"stable","default":true}
      ],
      "prohibited":[{"model":"model-d","effort":"max","reason":"fixture"}]}"#;

    #[test]
    fn only_launchable_unprohibited_routes_are_kept() {
        let catalog = Catalog::from_routes_json(ROUTES).unwrap();
        let values: Vec<String> = catalog
            .routes
            .iter()
            .map(|route| route.id().to_string())
            .collect();
        assert_eq!(values, ["claude/implement", "codex/implement:deep"]);
        assert_eq!(catalog.route_version, "v1");
    }

    #[test]
    fn another_schema_is_refused() {
        let error = Catalog::from_routes_json(
            r#"{"schema":"agent-routing-routes/2","route_version":"v","routes":[]}"#,
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("agent-routing-routes/2"));
    }

    #[test]
    fn options_name_profile_variant_model_and_effort() {
        let catalog = Catalog::from_routes_json(ROUTES).unwrap();
        let options = catalog.config_options(Some("codex/implement:deep"));
        assert_eq!(options[0]["id"], "model");
        assert_eq!(options[0]["category"], "model");
        assert_eq!(options[0]["currentValue"], "codex/implement:deep");
        assert_eq!(
            options[0]["options"][1]["name"],
            "implement:deep — model-b (xhigh)"
        );
        assert_eq!(catalog.config_options(None)[0]["currentValue"], "");
    }

    #[test]
    fn route_values_round_trip() {
        for value in ["claude/implement", "codex/review:deep-high"] {
            assert_eq!(RouteId::parse(value).unwrap().to_string(), value);
        }
        for value in ["claude", "/implement", "claude/", "claude/implement:"] {
            assert_eq!(RouteId::parse(value), None, "{value}");
        }
    }
}

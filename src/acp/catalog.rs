//! The route catalog: the routes `agent-routing routes --json` allows, as the
//! values of the front's `model` select.
//!
//! A value is `<backend>/<profile>` or `<backend>/<profile>:<variant>`. Only
//! routes on a backend this build launches are offered, and a route whose
//! model and effort routing also lists as prohibited is dropped.
//!
//! The parsed list is cached in
//! `${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/acp/routes.json` under the
//! `route_version` it came from and the routing source that produced it: the
//! resolved path of the routing program and the repository it answers from,
//! as `agent-routing root` prints it. A front uses a cache only when that
//! source is its own; a cache another source wrote, a fixture routing a probe
//! ran, say, is ignored as if there were none.
//!
//! Every session asks routing for its list as it opens, so a route routing
//! lists is offered by the next session that opens. The cache is what a
//! session falls back on: when routing fails, or has not answered within two
//! seconds, the session is answered from a cache of its own source, however
//! old, and the list is fetched again in the background, bounded by a
//! minute, for the next session. A cache whose `route_version` differs from
//! what a prompt's route resolution reports is refreshed the same way. A
//! refresh still running when the process ends is abandoned, and the cache
//! is only ever replaced whole. Identifying the routing source, once per
//! front, and fetching the list with no usable cache each wait up to five
//! seconds, so with no usable cache a session waits for routing up to ten
//! seconds and fails with the cause after that, or when routing fails.
//! A route a client selects, or a loaded session records, that the session's
//! list lacks is looked up in routing's list first, within the same bound,
//! and is refused only when routing does not list it either, naming the
//! `route_version` the list came from.
//!
//! A front that is not routed, because its routing setting is `off` or, under
//! `auto`, no routing program is there, offers each backend whose program is
//! on `PATH` as `<backend>/implement`, running the backend's own default. It
//! reads and writes no cache and never runs the routing program.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

use super::subprocess::{self, Stopped};

pub const ROUTES_SCHEMA: &str = "agent-routing-routes/1";
const CACHE_SCHEMA: &str = "agent-delegate-acp-routes/1";
/// How long a session with a cache to fall back on waits for routing.
const CURRENT_DEADLINE: Duration = Duration::from_secs(2);
/// How long a session with no cache waits for routing.
const UNCACHED_DEADLINE: Duration = Duration::from_secs(5);
/// How long a background refresh waits for routing.
const REFRESH_DEADLINE: Duration = Duration::from_secs(60);

/// The config option that switches tool detail on for a session.
pub const TOOLS_OPTION: &str = "tools";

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

    /// The option's readable name: profile, variant, model and effort, or,
    /// unrouted, the backend and that its default runs.
    pub fn name(&self) -> String {
        if self.model.is_empty() {
            return format!("{} — backend default ({})", self.backend, self.profile);
        }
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
        if self.model.is_empty() {
            return format!(
                "{} backend, unrouted: its own default model; a task's first line `agent-delegate: run --model MODEL --effort EFFORT` names one",
                self.backend
            );
        }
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

/// The launchable routes of one routing version, in routing's order; or,
/// unrouted, one entry per installed backend, which runs its own default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub route_version: String,
    pub routes: Vec<CatalogRoute>,
    /// Why the list is the installed backends rather than routing's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrouted: Option<crate::UnroutedCause>,
}

/// The profile an unrouted front's entries launch: it sets the sandbox and
/// lifecycle, and names no model.
pub const UNROUTED_PROFILE: &str = "implement";

impl Catalog {
    /// One entry per backend whose program is on `PATH`, each running the
    /// backend's own default under [`UNROUTED_PROFILE`].
    pub fn installed_backends(cause: crate::UnroutedCause) -> Self {
        let routes = [
            (crate::Backend::Claude, "claude"),
            (crate::Backend::Codex, "codex"),
            (crate::Backend::Pi, "pi"),
            (crate::Backend::OpenCode, crate::OPENCODE_PROGRAM),
            (crate::Backend::Antigravity, crate::ANTIGRAVITY_PROGRAM),
        ]
        .into_iter()
        .filter(|(_, program)| crate::program_present(std::ffi::OsStr::new(program)))
        .map(|(backend, _)| CatalogRoute {
            profile: UNROUTED_PROFILE.to_owned(),
            variant: None,
            backend: backend.as_str().to_owned(),
            provider: String::new(),
            model: String::new(),
            effort: String::new(),
            stability: String::new(),
            default: true,
        })
        .collect();
        Self {
            route_version: String::new(),
            routes,
            unrouted: Some(cause),
        }
    }

    /// Where the list came from, as a refusal names it.
    pub fn source(&self) -> String {
        match self.unrouted {
            Some(cause) => format!(
                "the installed backends, unrouted because {}",
                cause.describe()
            ),
            None => format!("agent-routing at route_version {}", self.route_version),
        }
    }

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
            unrouted: None,
        })
    }

    pub fn contains(&self, value: &str) -> bool {
        self.routes
            .iter()
            .any(|route| route.id().to_string() == value)
    }

    /// The `configOptions` list: the `model` select, its current value the
    /// session's selection or `""` when there is none, then the `tools`
    /// select, `off` or `on`. A value outside the model options leaves a
    /// client showing no current model and sending its own choice before
    /// the first prompt.
    pub fn config_options(&self, selected: Option<&str>, tools: bool) -> Value {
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
        }, {
            "id": TOOLS_OPTION, "name": "Tool detail", "category": "other", "type": "select",
            "currentValue": if tools { "on" } else { "off" },
            "options": [
                {"value": "off", "name": "Prose", "description": "The operator's prompts and the assistant's messages."},
                {"value": "on", "name": "Prose and tools", "description": "Reasoning, tool calls and tool results beside the prose."},
            ],
        }])
    }
}

/// The routing source a catalog came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Origin {
    /// The routing program's resolved path.
    program: PathBuf,
    /// The repository routing answers from, as `agent-routing root` prints
    /// it; none when it does not say.
    #[serde(default)]
    root: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct CacheFile {
    schema: String,
    fetched_at: DateTime<Utc>,
    #[serde(default)]
    origin: Option<Origin>,
    catalog: Catalog,
}

/// Where the catalog comes from: a routing program and a cache file.
#[derive(Debug, Clone)]
pub struct CatalogSource {
    program: OsString,
    cache: Option<PathBuf>,
    refreshing: Arc<AtomicBool>,
    origin: Arc<OnceLock<Option<Origin>>>,
}

impl CatalogSource {
    pub fn new(program: impl Into<OsString>, cache: Option<PathBuf>) -> Self {
        Self {
            program: program.into(),
            cache,
            refreshing: Arc::new(AtomicBool::new(false)),
            origin: Arc::new(OnceLock::new()),
        }
    }

    /// Whether this front routes: the routing setting, and whether its
    /// routing program is there.
    pub fn routing(&self) -> Result<crate::Routing> {
        crate::routing_for(&self.program)
    }

    /// Routing's list now, looked up because `route` is missing from the
    /// cached one, within the uncached wait. Unrouted, routing is not asked.
    pub fn fetch_for(&self, route: &str) -> Option<Catalog> {
        if !matches!(self.routing(), Ok(crate::Routing::Routed)) {
            return None;
        }
        match self.fetch(UNCACHED_DEADLINE) {
            Ok(catalog) => Some(catalog),
            Err(error) => {
                subprocess::diagnostic(&format!(
                    "route catalog not refreshed for {route}: {error:#}"
                ));
                None
            }
        }
    }

    /// The source this front's routing program is, resolved once.
    fn origin(&self) -> Option<Origin> {
        self.origin
            .get_or_init(|| {
                let program = resolve_program(&self.program)?;
                let root = subprocess::run(
                    &self.program,
                    &["root".to_owned()],
                    None,
                    UNCACHED_DEADLINE,
                    None,
                )
                .ok()
                .filter(|finished| finished.status.success())
                .and_then(|finished| String::from_utf8(finished.stdout).ok())
                .map(|root| root.trim().to_owned())
                .filter(|root| !root.is_empty());
                Some(Origin { program, root })
            })
            .clone()
    }

    /// `agent-routing` on `PATH`, cached in the user's cache directory.
    pub fn from_env() -> Self {
        Self::new("agent-routing", default_cache_path())
    }

    /// The catalog a new or loaded session offers: routing's answer now, or,
    /// when routing fails or is slower than the short wait, the cache, with
    /// the list fetched again behind it. Unrouted, the installed backends,
    /// and no cache is read or written.
    pub fn load(&self) -> Result<Catalog> {
        if let crate::Routing::Unrouted(cause) = self.routing()? {
            return Ok(Catalog::installed_backends(cause));
        }
        let Some(cache) = self.read_cache() else {
            return self.fetch(UNCACHED_DEADLINE);
        };
        self.fetch(CURRENT_DEADLINE).or_else(|error| {
            subprocess::diagnostic(&format!(
                "route catalog served from the cache of route_version {}: {error:#}",
                cache.catalog.route_version
            ));
            self.refresh_in_background();
            Ok(cache.catalog)
        })
    }

    /// Refresh the cache in the background when it holds another
    /// `route_version` than `current`.
    pub fn refresh_unless(&self, current: &str) {
        if !self
            .read_cache()
            .is_some_and(|cache| cache.catalog.route_version == current)
        {
            self.refresh_in_background();
        }
    }

    fn refresh_in_background(&self) {
        if self.refreshing.swap(true, Ordering::AcqRel) {
            return;
        }
        let source = self.clone();
        thread::spawn(move || {
            if let Err(error) = source.fetch(REFRESH_DEADLINE) {
                subprocess::diagnostic(&format!("route catalog not refreshed: {error:#}"));
            }
            source.refreshing.store(false, Ordering::Release);
        });
    }

    /// The cached catalog, when this front's routing source produced it.
    fn read_cache(&self) -> Option<CacheFile> {
        let bytes = crate::state_file::read(self.cache.as_deref()?).ok()?;
        let origin = self.origin()?;
        serde_json::from_slice::<CacheFile>(&bytes)
            .ok()
            .filter(|cache| cache.schema == CACHE_SCHEMA && cache.origin.as_ref() == Some(&origin))
    }

    fn fetch(&self, deadline: Duration) -> Result<Catalog> {
        let args = ["routes".to_owned(), "--json".to_owned()];
        let command = format!("{} routes --json", Path::new(&self.program).display());
        let finished = match subprocess::run(&self.program, &args, None, deadline, None) {
            Ok(finished) => finished,
            Err(Stopped::TimedOut(limit)) => {
                bail!("{command} did not answer within {}s", limit.as_secs())
            }
            Err(Stopped::Cancelled) => bail!("{command} was cancelled"),
            Err(Stopped::Failed(error)) => return Err(error),
        };
        if !finished.status.success() {
            let stderr = String::from_utf8_lossy(&finished.stderr);
            let detail = subprocess::redact(stderr.trim());
            if detail.is_empty() {
                bail!("{command} failed with {}", finished.status);
            }
            bail!("{command} failed with {}: {detail}", finished.status);
        }
        let stdout = String::from_utf8(finished.stdout)
            .with_context(|| format!("{command} answered non-UTF-8"))?;
        let catalog = Catalog::from_routes_json(&stdout)?;
        if let Some(path) = &self.cache {
            let cache = CacheFile {
                schema: CACHE_SCHEMA.to_owned(),
                fetched_at: Utc::now(),
                origin: self.origin(),
                catalog: catalog.clone(),
            };
            if let Err(error) = write_cache(path, &cache) {
                subprocess::diagnostic(&format!("route catalog cache not written: {error:#}"));
            }
        }
        Ok(catalog)
    }
}

/// `program`'s resolved path: itself when it names a path, else the first
/// executable of that name on `PATH`.
fn resolve_program(program: &std::ffi::OsStr) -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    let named = Path::new(program);
    let found = if named.components().count() > 1 {
        Some(named.to_path_buf())
    } else {
        std::env::split_paths(&std::env::var_os("PATH")?)
            .map(|dir| dir.join(named))
            .find(|candidate| {
                std::fs::metadata(candidate)
                    .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
            })
    };
    std::fs::canonicalize(found?).ok()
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
        let options = catalog.config_options(Some("codex/implement:deep"), false);
        assert_eq!(options[0]["id"], "model");
        assert_eq!(options[0]["category"], "model");
        assert_eq!(options[0]["currentValue"], "codex/implement:deep");
        assert_eq!(
            options[0]["options"][1]["name"],
            "implement:deep — model-b (xhigh)"
        );
        assert_eq!(catalog.config_options(None, false)[0]["currentValue"], "");
    }

    #[test]
    fn route_values_round_trip() {
        for value in [
            "claude/implement",
            "codex/review:deep-high",
            "antigravity/implement",
        ] {
            assert_eq!(RouteId::parse(value).unwrap().to_string(), value);
        }
        for value in ["claude", "/implement", "claude/", "claude/implement:"] {
            assert_eq!(RouteId::parse(value), None, "{value}");
        }
    }

    #[test]
    fn catalog_accepts_antigravity_routes() {
        let json = r#"{"schema":"agent-routing-routes/1","route_version":"v2",
          "routes":[
            {"profile":"implement","variant":null,"backend":"antigravity","provider":"lab-g","model":"model-g","effort":"high","stability":"stable","default":true}
          ],
          "prohibited":[]}"#;
        let catalog = Catalog::from_routes_json(json).unwrap();
        let values: Vec<String> = catalog
            .routes
            .iter()
            .map(|route| route.id().to_string())
            .collect();
        assert_eq!(values, ["antigravity/implement"]);
    }
}

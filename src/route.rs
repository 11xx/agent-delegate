use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::ffi::OsStr;
use std::path::Path;
use std::process::{Command, Stdio};

/// The routing command, looked up on `PATH`.
pub const ROUTING_PROGRAM: &str = "agent-routing";

/// The routing setting a command's `--routing` carries to every process it
/// starts. A backend's environment never carries it.
pub const ROUTING_VARIABLE: &str = "AGENT_DELEGATE_ROUTING";

/// How a command consults agent-routing: `--routing` (carried as
/// [`ROUTING_VARIABLE`]), else `routing` in the configuration file, else
/// `auto`.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, Eq, PartialEq, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum RoutingSetting {
    /// Route through agent-routing when it is on `PATH`; run unrouted when it
    /// is not.
    #[default]
    Auto,
    /// Route through agent-routing; a command that selects a route refuses
    /// when it is not on `PATH`.
    Required,
    /// Never ask agent-routing; every run is unrouted.
    Off,
}

impl RoutingSetting {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Required => "required",
            Self::Off => "off",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "auto" => Some(Self::Auto),
            "required" => Some(Self::Required),
            "off" => Some(Self::Off),
            _ => None,
        }
    }
}

/// Why a run was not routed.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum UnroutedCause {
    /// The setting is `auto` and `agent-routing` is not on `PATH`.
    Absent,
    /// The setting is `off`.
    Off,
}

impl UnroutedCause {
    pub const fn describe(self) -> &'static str {
        match self {
            Self::Absent => "agent-routing is not on PATH",
            Self::Off => "routing is off",
        }
    }
}

/// Whether a command's routes come from agent-routing.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Routing {
    Routed,
    Unrouted(UnroutedCause),
}

/// The routing setting in force and where it was set.
pub fn routing_setting() -> Result<(RoutingSetting, String)> {
    if let Some(value) = std::env::var_os(ROUTING_VARIABLE).filter(|value| !value.is_empty()) {
        let text = value.to_string_lossy();
        let setting = RoutingSetting::parse(&text).with_context(|| {
            format!(
                "{ROUTING_VARIABLE}={text:?} is not a routing setting: use auto, required or off"
            )
        })?;
        return Ok((setting, format!("--routing {}", setting.as_str())));
    }
    if let Some(setting) = crate::config::load()?.routing {
        return Ok((
            setting,
            format!(
                "routing = {} in {}",
                setting.as_str(),
                crate::config::path()?.display()
            ),
        ));
    }
    Ok((
        RoutingSetting::Auto,
        "the default routing = auto".to_owned(),
    ))
}

/// Whether this command's routes come from agent-routing, from the setting
/// and from `PATH` alone. A routing command that is on `PATH` and fails is
/// still routing: only its absence makes a run unrouted, and under
/// `required` its absence refuses.
pub fn routing() -> Result<Routing> {
    routing_for(OsStr::new(ROUTING_PROGRAM))
}

/// [`routing`] for a routing command at `program`: a path, which is present
/// when anything is there, or a name looked up on `PATH`.
pub fn routing_for(program: &OsStr) -> Result<Routing> {
    let (setting, source) = routing_setting()?;
    match setting {
        RoutingSetting::Off => Ok(Routing::Unrouted(UnroutedCause::Off)),
        _ if program_present(program) => Ok(Routing::Routed),
        RoutingSetting::Auto => Ok(Routing::Unrouted(UnroutedCause::Absent)),
        RoutingSetting::Required => {
            bail!("refused: routing is required ({source}) and {ROUTING_PROGRAM} is not on PATH")
        }
    }
}

/// Whether `program` is there: the path it names, or an entry of its name in
/// a `PATH` directory. Any entry counts, a dangling link or a file that
/// cannot run included, so a broken install is asked, and refuses, rather
/// than skipped.
pub fn program_present(program: &OsStr) -> bool {
    let named = Path::new(program);
    if named.components().count() > 1 {
        return std::fs::symlink_metadata(named).is_ok();
    }
    std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path)
            .filter(|dir| !dir.as_os_str().is_empty())
            .any(|dir| std::fs::symlink_metadata(dir.join(named)).is_ok())
    })
}

/// Refuse to ask routing when the setting is `off`.
fn ensure_routing_asked() -> Result<()> {
    let (setting, source) = routing_setting()?;
    if setting == RoutingSetting::Off {
        bail!("refused: routing is off ({source}); nothing asks {ROUTING_PROGRAM}");
    }
    Ok(())
}

/// Present on every [`Route`] so it cannot be built outside this crate. It
/// carries no data; its only job is to be unnameable outside this crate.
#[derive(Debug, Clone, Default, Serialize, Eq, PartialEq)]
pub(crate) struct Validated;

/// How a route's model was chosen.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum SelectionKind {
    /// The profile was resolved by `agent-routing` into a provider, model,
    /// and effort.
    #[default]
    Resolved,
    /// A caller named the model and `agent-routing` validated the explicit
    /// tuple against the profile's execution shape.
    OperatorDirected,
    /// A caller named a stable tier that ranks above the profile's own route
    /// and that the profile or its escalation sources seat: a directed
    /// selection routing policy accepts without an experimental opt-in.
    OperatorEscalation,
    /// No routing was asked: the backend ran what the caller named, and its
    /// own default for the rest, and nothing validated it.
    Unrouted,
}

impl SelectionKind {
    /// The name this kind carries in a run record.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Resolved => "resolved",
            Self::OperatorDirected => "operator-directed",
            Self::OperatorEscalation => "operator-escalation",
            Self::Unrouted => "unrouted",
        }
    }

    /// Whether a caller named the tuple, so it is revalidated rather than
    /// resolved.
    pub const fn is_directed(self) -> bool {
        matches!(self, Self::OperatorDirected | Self::OperatorEscalation)
    }
}

/// A validated selection for one task.
///
/// A resolved route comes from `agent-routing resolve`, which maps the
/// profile to a model. An operator-directed route comes from `agent-routing
/// validate`, which checks an explicit tuple and resolves nothing. Both paths
/// end in this type, which carries a private witness, so a caller cannot hand
/// a model of its choosing straight to an invocation builder: a route is
/// something the routing CLI returned, never something a caller asserts.
#[derive(Debug, Clone, Serialize, Eq, PartialEq)]
pub struct Route {
    /// The author coordinate supplied by the caller, before resolver canonicalization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    /// The resolver's review constraints and independence outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<serde_json::Value>,
    /// Present so a `Route` cannot be built outside this crate. Every other
    /// field is public to read, and a caller that could also write them could
    /// hand a model of its choosing straight to an invocation builder — which
    /// is the pool guard bypassed, since the guard lives in the routing CLI.
    #[serde(skip_serializing)]
    pub(crate) validated: Validated,
    pub selection_kind: SelectionKind,
    pub backend: String,
    /// Empty only on an unrouted route whose caller named none, where the
    /// backend's default runs; an empty value is not recorded.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub effort: String,
    /// The model identity handed to the backend CLI. For an
    /// operator-directed route this is the validated `backend_model`, which is
    /// not always the roster id the caller named. Empty only on an unrouted
    /// route whose caller named none.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub model: String,
    pub profile: String,
    /// Empty only on an unrouted route whose caller named none.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub provider: String,
    /// The routing version that answered; empty on an unrouted route.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub route_version: String,
    /// The routing stability of the tuple; empty on an unrouted route.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub stability: String,
    /// The plan whose allowance this route spends on a model another
    /// subscription already pays for. Present only when a caller crossed
    /// pools deliberately, because whoever reads a spent allowance later is
    /// looking for exactly that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_pool: Option<String>,
    /// Operator-directed only: the base execution-shape profile. It is the
    /// profile the caller named, with no variant, and it supplies sandbox and
    /// lifecycle setup rather than a model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_profile: Option<String>,
    /// Operator-directed only: the roster identity the caller named, which
    /// `model` may spell differently for the backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_model: Option<String>,
    /// Operator-directed only: the backend identity held in `model`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_model: Option<String>,
    /// Operator-directed only: the claimed instruction that named this tuple.
    /// It records provenance, not proof that a human issued it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Directed only: how the tuple ranks against the profile's own route in
    /// its pool (`same`, `upgrade`, `lateral`, `downgrade`, `unranked`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
    /// Directed only: the profile's own route as `<model>#<effort>`, absent
    /// when no route answered the backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<String>,
    /// Directed only: validation accepted the tuple as one the operator
    /// named, which opts a non-seated tier in without calling it an
    /// experiment. Absent from the record when false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub operator_named: bool,
    /// Unrouted only: why no routing was asked, and what the backend chose
    /// for itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrouted: Option<Unrouted>,
}

/// What an unrouted run records beside the values its caller named.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct Unrouted {
    pub cause: UnroutedCause,
    /// Each of `model`, `effort` and `provider` the run did not name, which
    /// the backend's own default supplies.
    #[serde(default)]
    pub backend_default: Vec<String>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// The JSON shape emitted by `agent-routing resolve --json`, and the route
/// shape retained in a stored run record.
#[derive(Debug, Deserialize)]
pub(crate) struct RouteJson {
    #[serde(default)]
    author: Option<String>,
    #[serde(default)]
    review: Option<serde_json::Value>,
    backend: String,
    #[serde(default)]
    effort: String,
    #[serde(default)]
    model: String,
    profile: String,
    #[serde(default)]
    provider: String,
    #[serde(default)]
    route_version: String,
    #[serde(default)]
    stability: String,
    #[serde(default)]
    cross_pool: Option<String>,
    #[serde(default)]
    selection_kind: SelectionKind,
    #[serde(default)]
    base_profile: Option<String>,
    #[serde(default)]
    canonical_model: Option<String>,
    #[serde(default)]
    backend_model: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    direction: Option<String>,
    #[serde(default)]
    baseline: Option<String>,
    #[serde(default)]
    operator_named: bool,
    #[serde(default)]
    unrouted: Option<Unrouted>,
}

#[cfg(test)]
impl RouteJson {
    /// A resolved route of an invented model, for unit tests.
    pub(crate) fn fixture(model: &str, effort: &str) -> Self {
        serde_json::from_value(serde_json::json!({
            "backend": "claude", "effort": effort, "model": model, "profile": "implement",
            "provider": "fixture", "route_version": "fixture", "stability": "stable"
        }))
        .expect("fixture route")
    }
}

impl From<RouteJson> for Route {
    fn from(route: RouteJson) -> Self {
        Self {
            validated: Validated,
            author: route.author,
            review: route.review,
            selection_kind: route.selection_kind,
            backend: route.backend,
            effort: route.effort,
            model: route.model,
            profile: route.profile,
            provider: route.provider,
            route_version: route.route_version,
            stability: route.stability,
            cross_pool: route.cross_pool,
            base_profile: route.base_profile,
            canonical_model: route.canonical_model,
            backend_model: route.backend_model,
            reason: route.reason,
            direction: route.direction,
            baseline: route.baseline,
            operator_named: route.operator_named,
            unrouted: route.unrouted,
        }
    }
}

/// The JSON shape emitted by `agent-routing validate --json`. `profile`
/// repeats `base_profile` on a validated selection, because validation accepts
/// no variant; the base id is the one a route records.
#[derive(Debug, Deserialize)]
pub(crate) struct SelectionJson {
    backend: String,
    backend_model: String,
    base_profile: String,
    canonical_model: String,
    effort: String,
    provider: String,
    reason: String,
    route_version: String,
    stability: String,
    #[serde(default)]
    cross_pool: Option<String>,
    #[serde(default = "operator_directed")]
    selection_kind: SelectionKind,
    #[serde(default)]
    direction: Option<String>,
    #[serde(default)]
    baseline: Option<String>,
}

fn operator_directed() -> SelectionKind {
    SelectionKind::OperatorDirected
}

impl From<SelectionJson> for Route {
    fn from(selection: SelectionJson) -> Self {
        Self {
            validated: Validated,
            author: None,
            review: None,
            // Validation names a directed kind; a resolved kind here would let
            // a caller's tuple pass for a profile's own route.
            selection_kind: if selection.selection_kind.is_directed() {
                selection.selection_kind
            } else {
                SelectionKind::OperatorDirected
            },
            backend: selection.backend,
            effort: selection.effort,
            // `model` is what the backend CLI receives; the roster identity
            // the caller named is retained beside it.
            model: selection.backend_model.clone(),
            profile: selection.base_profile.clone(),
            provider: selection.provider,
            route_version: selection.route_version,
            stability: selection.stability,
            cross_pool: selection.cross_pool,
            base_profile: Some(selection.base_profile),
            canonical_model: Some(selection.canonical_model),
            backend_model: Some(selection.backend_model),
            reason: Some(selection.reason),
            direction: selection.direction,
            baseline: selection.baseline,
            operator_named: false,
            unrouted: None,
        }
    }
}

/// Inputs for one invocation of the central route resolver.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RouteRequest {
    /// Diff author coordinate; valid only for review resolution.
    pub author: Option<String>,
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
            author: None,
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

    if let Some(author) = &request.author {
        args.extend(["--author".to_owned(), author.clone()]);
    }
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

/// Inputs for one `agent-routing validate` call: an explicit model tuple
/// checked against a base execution-shape profile. Nothing here is resolved
/// from the profile; the profile supplies permissions, sandbox and lifecycle
/// defaults only.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DirectedRequest {
    pub profile: String,
    pub backend: String,
    pub model: String,
    pub effort: String,
    pub provider: String,
    pub reason: String,
    pub allow_experimental: bool,
    pub allow_cross_pool: bool,
    /// The operator named this exact tuple. Routing then accepts a tier it
    /// would otherwise call experimental, still enforcing bans and pool
    /// support.
    pub operator_named: bool,
}

impl DirectedRequest {
    pub fn new(
        profile: impl Into<String>,
        backend: impl Into<String>,
        model: impl Into<String>,
        effort: impl Into<String>,
        provider: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            profile: profile.into(),
            backend: backend.into(),
            model: model.into(),
            effort: effort.into(),
            provider: provider.into(),
            reason: reason.into(),
            allow_experimental: false,
            allow_cross_pool: false,
            operator_named: false,
        }
    }
}

/// What a caller asked an unrouted run for. Every value is passed to the
/// backend as given; one left out is the backend's own default.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct UnroutedRequest {
    pub profile: String,
    pub backend: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub provider: Option<String>,
    /// The instruction that named the values, recorded as given.
    pub reason: Option<String>,
    /// Diff author coordinate; valid only for a review profile.
    pub author: Option<String>,
}

/// Build the route of a run no routing is asked about.
///
/// A variant names a route routing resolves, so one is refused. A review
/// records its author and that nothing assessed its independence.
pub fn unrouted_route(request: UnroutedRequest, cause: UnroutedCause) -> Result<Route> {
    if request.profile.contains(':') {
        bail!(
            "refused: a variant names a route agent-routing resolves, and this run is unrouted ({}); name --model and --effort instead",
            cause.describe()
        );
    }
    if request.author.is_some() && request.profile != "review" {
        bail!("refused: --author requires --profile review");
    }
    let named = |value: Option<String>| value.filter(|value| !value.is_empty());
    let (model, effort, provider) = (
        named(request.model),
        named(request.effort),
        named(request.provider),
    );
    let backend_default = [
        ("model", &model),
        ("effort", &effort),
        ("provider", &provider),
    ]
    .into_iter()
    .filter(|(_, value)| value.is_none())
    .map(|(name, _)| name.to_owned())
    .collect();
    let review = (request.profile == "review").then(|| {
        serde_json::json!({
            "author": request.author,
            "independence": "unassessed",
            "reason": format!(
                "unrouted ({}): no routing assessed this review's independence or the reviewer's eligibility",
                cause.describe()
            ),
        })
    });
    Ok(Route {
        author: request.author,
        review,
        validated: Validated,
        selection_kind: SelectionKind::Unrouted,
        backend: request.backend,
        effort: effort.unwrap_or_default(),
        model: model.unwrap_or_default(),
        profile: request.profile,
        provider: provider.unwrap_or_default(),
        route_version: String::new(),
        stability: String::new(),
        cross_pool: None,
        base_profile: None,
        canonical_model: None,
        backend_model: None,
        reason: named(request.reason),
        direction: None,
        baseline: None,
        operator_named: false,
        unrouted: Some(Unrouted {
            cause,
            backend_default,
        }),
    })
}

/// `value`, or `None` when the route leaves it to the backend.
pub fn named(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

impl Route {
    /// Whether no routing was asked about this route.
    pub fn is_unrouted(&self) -> bool {
        self.selection_kind == SelectionKind::Unrouted
    }

    /// The model the backend is handed, `None` when its default runs.
    pub fn named_model(&self) -> Option<&str> {
        named(&self.model)
    }

    /// The route as Arc records a dispatch's: `<model>#<effort> via
    /// <backend>`, and for an unrouted run, `unrouted` before it with
    /// `backend-default` for each value the backend chose.
    pub fn dispatch_coordinate(&self) -> String {
        if !self.is_unrouted() {
            return format!("{}#{} via {}", self.model, self.effort, self.backend);
        }
        let shown = |value: &str| named(value).unwrap_or("backend-default").to_owned();
        format!(
            "unrouted {}#{} via {}",
            shown(&self.model),
            shown(&self.effort),
            self.backend
        )
    }

    /// The unrouted request that keeps this route's own values, for a
    /// follow-up of its run that names nothing new.
    pub fn unrouted_request(&self) -> UnroutedRequest {
        UnroutedRequest {
            profile: self
                .base_profile
                .clone()
                .unwrap_or_else(|| self.profile.split(':').next().unwrap_or("").to_owned()),
            backend: self.backend.clone(),
            model: named(self.canonical_model.as_deref().unwrap_or(&self.model)).map(str::to_owned),
            effort: named(&self.effort).map(str::to_owned),
            provider: named(&self.provider).map(str::to_owned),
            reason: self.reason.clone(),
            author: self.author.clone(),
        }
    }

    /// An unrouted route's line for a launch, `status` or a log: why it is
    /// unrouted and each value, named or the backend's default.
    pub fn describe_unrouted(&self) -> Option<String> {
        let unrouted = self.unrouted.as_ref()?;
        let shown = |value: &str| named(value).unwrap_or("backend default").to_owned();
        Some(format!(
            "unrouted ({}): model={} effort={} provider={} backend={}; nothing validated it",
            unrouted.cause.describe(),
            shown(&self.model),
            shown(&self.effort),
            shown(&self.provider),
            self.backend
        ))
    }

    /// Check an author against the retained review route without switching its tuple.
    pub fn resolve_review_author(&self, author: &str) -> Result<Route> {
        if self.selection_kind.is_directed() {
            bail!("refused: --author cannot accompany a directed tuple");
        }
        if self.is_unrouted() {
            let Routing::Unrouted(cause) = routing()? else {
                bail!("refused: this run is unrouted and agent-routing is now on PATH; resume it with --profile or --variant to resolve a route");
            };
            let mut request = self.unrouted_request();
            request.author = Some(author.to_owned());
            return unrouted_route(request, cause);
        }
        let (profile, variant) = self
            .profile
            .split_once(':')
            .map_or((self.profile.as_str(), None), |(p, v)| (p, Some(v)));
        let mut request = RouteRequest::new(profile, &self.backend);
        request.variant = variant.map(str::to_owned);
        request.author = Some(author.to_owned());
        let route = resolve_route(&request)?;
        if route.backend != self.backend
            || route.model != self.model
            || route.effort != self.effort
            || route.provider != self.provider
        {
            bail!("refused: author-aware follow-up would change the retained route; start a fresh run");
        }
        Ok(route)
    }

    /// Reproduce the request that validates this route's explicit tuple.
    ///
    /// Present only for an operator-directed route: a resolved route has no
    /// explicit tuple to reproduce, and a stored record missing part of one
    /// cannot be revalidated.
    ///
    /// The opt-ins are derived from the recorded selection rather than
    /// stored again: a selection recorded as operator-named was accepted as
    /// named, one recorded as anything else but stable was accepted as
    /// experimental, and a recorded pool crossing was accepted
    /// deliberately. Revalidating with
    /// them rechecks the fences against current policy without turning an old
    /// approval into a new one.
    pub fn directed_request(&self) -> Result<DirectedRequest> {
        if !self.selection_kind.is_directed() {
            bail!(
                "route {:?} was resolved from profile {:?}, not selected directly",
                self.model,
                self.profile
            );
        }
        let required = |name: &str, value: &Option<String>| -> Result<String> {
            value
                .clone()
                .with_context(|| format!("operator-directed route is missing its {name}"))
        };
        Ok(DirectedRequest {
            profile: required("base profile", &self.base_profile)?,
            backend: self.backend.clone(),
            model: required("canonical model", &self.canonical_model)?,
            effort: self.effort.clone(),
            provider: self.provider.clone(),
            reason: required("reason", &self.reason)?,
            allow_experimental: self.stability != "stable" && !self.operator_named,
            allow_cross_pool: self.cross_pool.is_some(),
            operator_named: self.operator_named,
        })
    }

    /// Render the validated tuple the way a refusal or a log line names it.
    pub fn directed_tuple(&self) -> String {
        let model = self.canonical_model.as_deref().unwrap_or(&self.model);
        format!(
            "{model}#{} on {} via {}",
            self.effort, self.provider, self.backend
        )
    }
}

/// Build the argument vector for `agent-routing validate` without running it.
pub fn validate_command_args(request: &DirectedRequest) -> Vec<String> {
    let mut args = vec![
        "validate".to_owned(),
        "--profile".to_owned(),
        request.profile.clone(),
        "--backend".to_owned(),
        request.backend.clone(),
        "--model".to_owned(),
        request.model.clone(),
        "--effort".to_owned(),
        request.effort.clone(),
        "--provider".to_owned(),
        request.provider.clone(),
        "--reason".to_owned(),
        request.reason.clone(),
    ];
    if request.allow_experimental {
        args.push("--allow-experimental".to_owned());
    }
    if request.operator_named {
        args.push("--operator-named".to_owned());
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
    /// The payload as the resolver wrote it.
    #[serde(skip)]
    pub payload: serde_json::Value,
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
        payload: value,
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

/// Render a directed-selection refusal as its kind and its message.
///
/// A caller branches on the kind — a prohibited tier is not an unknown model,
/// and the two call for different actions — so a prose-only rendering would
/// leave it nothing to branch on.
///
/// `offered` names the stability opt-ins the caller's command accepts. A
/// stability refusal's own advice is replaced by advice naming only those,
/// since routing cannot know which of its flags this command passes through.
pub fn describe_selection_refusal(refusal: &Refusal, offered: &[OptIn]) -> String {
    let message = if refusal.kind == "stability" {
        offer_opt_ins(&refusal.message, offered)
    } else {
        refusal.message.clone()
    };
    format!("refused by routing policy ({}): {message}", refusal.kind)
}

/// A stability opt-in a directed selection can pass through to routing.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum OptIn {
    /// `--allow-experimental`: run a tier routing does not seat, as an
    /// experiment.
    Experimental,
    /// `--operator-named`: run a tier routing does not seat because the
    /// operator named this exact tuple.
    OperatorNamed,
}

impl OptIn {
    /// Both opt-ins, for a command that names a fresh tuple.
    pub const ALL: [OptIn; 2] = [OptIn::Experimental, OptIn::OperatorNamed];

    pub const fn flag(self) -> &'static str {
        match self {
            Self::Experimental => "--allow-experimental",
            Self::OperatorNamed => "--operator-named",
        }
    }

    const fn advice(self) -> &'static str {
        match self {
            Self::Experimental => "--allow-experimental to opt in",
            Self::OperatorNamed => "--operator-named when the operator named this exact tuple",
        }
    }
}

/// Cut a stability message's own `pass <flag>` advice and append advice for
/// the opt-ins in `offered`.
fn offer_opt_ins(message: &str, offered: &[OptIn]) -> String {
    let first_flag = OptIn::ALL
        .iter()
        .filter_map(|opt_in| message.find(opt_in.flag()))
        .min();
    let kept = match first_flag.and_then(|at| message[..at].rfind("pass ")) {
        Some(at) => {
            message[..at].trim_end_matches(|c: char| c == ';' || c == ',' || c.is_whitespace())
        }
        None => message,
    };
    if offered.is_empty() {
        return kept.to_owned();
    }
    let advice = offered
        .iter()
        .map(|opt_in| opt_in.advice())
        .collect::<Vec<_>>()
        .join(", or ");
    format!("{kept}; pass {advice}")
}

/// Parse JSON obtained directly from the resolver process.
pub(crate) fn parse_route(raw_json: &str) -> Result<Route> {
    let route: RouteJson =
        serde_json::from_str(raw_json).context("parse agent-routing route JSON")?;
    let mut route: Route = route.into();
    // `resolve` chooses the tuple from the profile and reports no explicit
    // selection, whatever a foreign JSON body claims.
    route.selection_kind = SelectionKind::Resolved;
    route.base_profile = None;
    route.canonical_model = None;
    route.backend_model = None;
    route.reason = None;
    route.operator_named = false;
    route.unrouted = None;
    require_answered(&route)?;
    Ok(route)
}

/// Refuse a routing answer that leaves out part of the route, which a
/// stored record may lack only when it is unrouted.
fn require_answered(route: &Route) -> Result<()> {
    for (name, value) in [
        ("backend", &route.backend),
        ("model", &route.model),
        ("effort", &route.effort),
        ("provider", &route.provider),
        ("route_version", &route.route_version),
        ("stability", &route.stability),
    ] {
        if value.is_empty() {
            bail!("agent-routing answered a route with no {name}");
        }
    }
    Ok(())
}

/// Parse JSON obtained directly from the selection validator.
pub(crate) fn parse_selection(raw_json: &str) -> Result<Route> {
    let selection: SelectionJson =
        serde_json::from_str(raw_json).context("parse agent-routing selection JSON")?;
    let route = selection.into();
    require_answered(&route)?;
    Ok(route)
}

/// Resolve a route through the separate `agent-routing` policy CLI, found on
/// `PATH`.
///
/// Refused when the routing setting is `off`.
pub fn resolve_route(request: &RouteRequest) -> Result<Route> {
    ensure_routing_asked()?;
    resolve_route_from(ROUTING_PROGRAM, request)
}

/// Resolve a route through the policy CLI at `program`.
///
/// The route still comes from a resolver process's answer, never from the
/// caller; `program` only says which process to ask, so a caller that must
/// not depend on the process-wide `PATH` can name the resolver directly.
pub fn resolve_route_from(program: impl AsRef<OsStr>, request: &RouteRequest) -> Result<Route> {
    check_resolution_request(request)?;
    let output = Command::new(program)
        .args(route_command_args(request))
        .stdin(Stdio::null())
        .output()
        .context("run agent-routing route resolver")?;
    interpret_resolution(request, output.status, &output.stdout, &output.stderr)
}

/// Refuse a request no resolver is asked about.
pub(crate) fn check_resolution_request(request: &RouteRequest) -> Result<()> {
    if request.author.is_some() && request.profile != "review" {
        bail!("refused: --author requires --profile review (or a review variant)");
    }
    Ok(())
}

/// The route a resolver process answered for `request`, or its refusal, from
/// the process's exit status and output.
pub(crate) fn interpret_resolution(
    request: &RouteRequest,
    status: std::process::ExitStatus,
    stdout: &[u8],
    stderr: &[u8],
) -> Result<Route> {
    if !status.success() {
        let stderr = String::from_utf8_lossy(stderr);
        if let Some(refusal) = parse_refusal(&stderr) {
            return Err(crate::receipt::RoutingRefused {
                message: describe_refusal(&refusal),
                payload: refusal.payload,
            }
            .into());
        }
        let detail = stderr.trim();
        if detail.is_empty() {
            bail!("agent-routing route resolution failed with {status}");
        }
        bail!("agent-routing route resolution failed with {status}: {detail}");
    }
    let stdout = std::str::from_utf8(stdout).context("agent-routing returned non-UTF-8 JSON")?;
    let mut route = parse_route(stdout)?;
    route.author = request.author.clone();
    Ok(route)
}

/// Validate an explicit model selection through `agent-routing validate`.
///
/// The routing CLI owns every fence this selection crosses — prohibited
/// tiers, unknown models and efforts, backend support, model role, pool
/// membership, stability — and reports each refusal as a kind and a message.
/// Delegate adds no policy of its own here. `offered` is the stability
/// opt-ins the caller can pass, which a refusal names instead of routing's.
///
/// Refused when the routing setting is `off`.
pub fn validate_selection(request: &DirectedRequest, offered: &[OptIn]) -> Result<Route> {
    ensure_routing_asked()?;
    let output = Command::new(ROUTING_PROGRAM)
        .args(validate_command_args(request))
        .stdin(Stdio::null())
        .output()
        .context("run agent-routing selection validator")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if let Some(refusal) = parse_refusal(&stderr) {
            return Err(crate::receipt::RoutingRefused {
                message: describe_selection_refusal(&refusal, offered),
                payload: refusal.payload,
            }
            .into());
        }
        let detail = stderr.trim();
        if detail.is_empty() {
            bail!(
                "agent-routing selection validation failed with {}",
                output.status
            );
        }
        bail!(
            "agent-routing selection validation failed with {}: {detail}",
            output.status
        );
    }

    let stdout =
        String::from_utf8(output.stdout).context("agent-routing returned non-UTF-8 JSON")?;
    let mut route = parse_selection(&stdout)?;
    route.operator_named = request.operator_named;
    Ok(route)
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
            r#"{"schema":"agent-routing-refusal/1","kind":"pool","message":"m","model":"frontier-model-1","plan":"Fixture plan, a small flat subscription","alternative":"openai-codex","override":"--allow-cross-pool"}"#,
            "\n"
        );
        let refusal = parse_refusal(stderr).expect("payload on the last line");
        assert_eq!(refusal.kind, "pool");
        let rendered = describe_refusal(&refusal);
        assert!(rendered.contains("frontier-model-1"), "{rendered}");
        assert!(
            rendered.contains("Fixture plan, a small flat subscription"),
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
            author: _,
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

    /// Validation is a different question from resolution, and it is the only
    /// request that names a model. It carries the whole tuple, so a caller
    /// cannot reach `validate` with a partial selection.
    #[test]
    fn a_directed_request_carries_the_whole_tuple_to_the_validator() {
        let mut request = DirectedRequest::new(
            "implement",
            "claude",
            "fixture-model",
            "medium",
            "anthropic",
            "operator directed",
        );
        let args = validate_command_args(&request);
        assert_eq!(args[0], "validate");
        for pair in [
            ["--profile", "implement"],
            ["--backend", "claude"],
            ["--model", "fixture-model"],
            ["--effort", "medium"],
            ["--provider", "anthropic"],
            ["--reason", "operator directed"],
        ] {
            assert!(
                args.windows(2).any(|window| window == pair),
                "missing {pair:?} in {args:?}"
            );
        }
        assert!(!args.contains(&"--variant".to_owned()));

        request.allow_experimental = true;
        request.allow_cross_pool = true;
        let args = validate_command_args(&request);
        assert!(args.contains(&"--allow-experimental".to_owned()));
        assert!(args.contains(&"--allow-cross-pool".to_owned()));
    }

    const DIRECTED_JSON: &str = r#"{"allow_cross_pool":false,"allow_experimental":true,"backend":"claude","backend_model":"fixture-backend-model","base_profile":"implement","canonical_model":"fixture-model","effort":"medium","model":"fixture-model","profile":"implement","provider":"anthropic","reason":"operator directed","rostered":false,"route_version":"6157ec39341d","selection_kind":"operator-directed","stability":"experimental"}"#;

    #[test]
    fn a_validated_selection_keeps_both_model_identities() {
        let route = parse_selection(DIRECTED_JSON).unwrap();
        assert_eq!(route.selection_kind, SelectionKind::OperatorDirected);
        assert_eq!(route.canonical_model.as_deref(), Some("fixture-model"));
        assert_eq!(
            route.backend_model.as_deref(),
            Some("fixture-backend-model")
        );
        assert_eq!(
            route.model, "fixture-backend-model",
            "the backend gets its id"
        );
        assert_eq!(route.base_profile.as_deref(), Some("implement"));
        assert_eq!(route.profile, "implement", "and no variant is invented");
        assert_eq!(route.reason.as_deref(), Some("operator directed"));
        assert_eq!(route.effort, "medium");
        assert_eq!(route.provider, "anthropic");
        assert_eq!(route.backend, "claude");
        assert_eq!(route.route_version, "6157ec39341d");
        assert_eq!(route.stability, "experimental");
    }

    #[test]
    fn a_stored_directed_route_reproduces_its_validation_request() {
        let route = parse_selection(DIRECTED_JSON).unwrap();
        let request = route.directed_request().unwrap();
        assert_eq!(request.profile, "implement");
        assert_eq!(request.backend, "claude");
        assert_eq!(request.model, "fixture-model");
        assert_eq!(request.effort, "medium");
        assert_eq!(request.provider, "anthropic");
        assert_eq!(request.reason, "operator directed");
        assert!(
            request.allow_experimental,
            "an unrostered selection was accepted as experimental"
        );
        assert!(
            !request.allow_cross_pool,
            "no crossing was recorded, so none is requested"
        );
        assert_eq!(
            route.directed_tuple(),
            "fixture-model#medium on anthropic via claude"
        );
    }

    const ESCALATION_JSON: &str = r#"{"allow_cross_pool":false,"allow_experimental":false,"backend":"codex","backend_model":"fixture-planner","base_profile":"explore","baseline":"fixture-workhorse#max","canonical_model":"fixture-planner","direction":"upgrade","effort":"xhigh","model":"fixture-planner","profile":"explore","provider":"openai-codex","reason":"operator directed","rostered":false,"route_version":"6157ec39341d","selection_kind":"operator-escalation","stability":"stable"}"#;

    #[test]
    fn a_stable_escalation_keeps_its_kind_direction_and_baseline() {
        let route = parse_selection(ESCALATION_JSON).unwrap();
        assert_eq!(route.selection_kind, SelectionKind::OperatorEscalation);
        assert_eq!(route.direction.as_deref(), Some("upgrade"));
        assert_eq!(route.baseline.as_deref(), Some("fixture-workhorse#max"));
        assert_eq!(route.stability, "stable");
        let request = route.directed_request().unwrap();
        assert_eq!(request.model, "fixture-planner");
        assert!(
            !request.allow_experimental,
            "a stable escalation revalidates without the experimental opt-in"
        );
        let stored: Route =
            serde_json::from_value::<RouteJson>(serde_json::to_value(&route).unwrap())
                .unwrap()
                .into();
        assert_eq!(stored, route, "a run record round-trips the escalation");
    }

    #[test]
    fn a_selection_that_names_no_kind_is_operator_directed() {
        let raw = DIRECTED_JSON.replace(r#""selection_kind":"operator-directed","#, "");
        let route = parse_selection(&raw).unwrap();
        assert_eq!(route.selection_kind, SelectionKind::OperatorDirected);
        assert!(route.direction.is_none() && route.baseline.is_none());
        let resolved = DIRECTED_JSON.replace("operator-directed", "resolved");
        assert_eq!(
            parse_selection(&resolved).unwrap().selection_kind,
            SelectionKind::OperatorDirected,
            "validation output never passes for a resolved route"
        );
    }

    #[test]
    fn a_recorded_crossing_is_reproduced_as_a_deliberate_opt_in() {
        let raw = r#"{"allow_cross_pool":true,"allow_experimental":true,"backend":"pi","backend_model":"fixture-model-b","base_profile":"implement","canonical_model":"fixture-model-b","cross_pool":"a small flat subscription","effort":"medium","model":"fixture-model-b","profile":"implement","provider":"openai-codex","reason":"operator directed","rostered":false,"route_version":"6157ec39341d","selection_kind":"operator-directed","stability":"experimental"}"#;
        let route = parse_selection(raw).unwrap();
        assert_eq!(
            route.cross_pool.as_deref(),
            Some("a small flat subscription")
        );
        assert!(route.directed_request().unwrap().allow_cross_pool);
    }

    #[test]
    fn a_resolved_route_has_no_explicit_tuple_to_reproduce() {
        let route = parse_route(
            r#"{"backend":"codex","effort":"low","model":"example-model-1","profile":"extract","provider":"openai-codex","route_version":"v","stability":"stable"}"#,
        )
        .unwrap();
        assert_eq!(route.selection_kind, SelectionKind::Resolved);
        assert!(route.directed_request().is_err());
    }

    /// `resolve` chooses the tuple, so its output can never claim an explicit
    /// selection, however the resolver body is written.
    #[test]
    fn resolver_json_cannot_claim_an_operator_directed_selection() {
        let route = parse_route(DIRECTED_JSON).unwrap();
        assert_eq!(route.selection_kind, SelectionKind::Resolved);
        assert!(route.base_profile.is_none());
        assert!(route.canonical_model.is_none());
        assert!(route.backend_model.is_none());
        assert!(route.reason.is_none());
    }

    #[test]
    fn a_selection_kind_renders_as_its_recorded_name() {
        for kind in [
            SelectionKind::Resolved,
            SelectionKind::OperatorDirected,
            SelectionKind::OperatorEscalation,
        ] {
            assert_eq!(
                serde_json::to_value(kind).unwrap(),
                serde_json::json!(kind.as_str())
            );
        }
    }

    #[test]
    fn a_selection_refusal_reads_as_its_kind_and_message() {
        let stderr = concat!(
            "agent-routing: cannot validate operator-directed selection\n",
            r#"{"schema":"agent-routing-refusal/1","kind":"prohibited","message":"prohibited: fixture-model-b at max"}"#,
            "\n"
        );
        let rendered = describe_selection_refusal(&parse_refusal(stderr).unwrap(), &OptIn::ALL);
        assert!(rendered.contains("(prohibited)"), "{rendered}");
        assert!(
            rendered.contains("prohibited: fixture-model-b at max"),
            "{rendered}"
        );
    }

    fn unrouted(model: Option<&str>, effort: Option<&str>) -> Route {
        unrouted_route(
            UnroutedRequest {
                profile: "implement".into(),
                backend: "claude".into(),
                model: model.map(str::to_owned),
                effort: effort.map(str::to_owned),
                ..UnroutedRequest::default()
            },
            UnroutedCause::Absent,
        )
        .unwrap()
    }

    /// An unrouted record names what the caller asked for and which values
    /// the backend chose, and fills no routing field: a record carrying a
    /// route version, a stability or an invented model would read as a
    /// route routing resolved.
    #[test]
    fn an_unrouted_route_records_only_what_was_named() {
        let json = serde_json::to_value(unrouted(Some("fixture-model"), None)).unwrap();
        assert_eq!(json["selection_kind"], "unrouted");
        assert_eq!(json["model"], "fixture-model");
        assert_eq!(json["unrouted"]["cause"], "absent");
        assert_eq!(
            json["unrouted"]["backend_default"],
            serde_json::json!(["effort", "provider"])
        );
        for field in ["effort", "provider", "route_version", "stability", "review"] {
            assert!(json.get(field).is_none(), "{field} invented: {json}");
        }
        let bare = serde_json::to_value(unrouted(None, None)).unwrap();
        assert!(bare.get("model").is_none(), "{bare}");
        let stored: Route = serde_json::from_value::<RouteJson>(json.clone())
            .unwrap()
            .into();
        assert_eq!(
            serde_json::to_value(stored).unwrap(),
            json,
            "a run record round-trips it"
        );
    }

    #[test]
    fn an_unrouted_route_refuses_a_variant() {
        let error = unrouted_route(
            UnroutedRequest {
                profile: "implement:fixture".into(),
                backend: "claude".into(),
                ..UnroutedRequest::default()
            },
            UnroutedCause::Off,
        )
        .unwrap_err();
        let text = format!("{error:#}");
        assert!(
            text.contains("variant") && text.contains("routing is off"),
            "{text}"
        );
    }

    /// An unrouted review says nothing assessed its independence, so no
    /// reader takes it for an independent review.
    #[test]
    fn an_unrouted_review_claims_no_independence() {
        let route = unrouted_route(
            UnroutedRequest {
                profile: "review".into(),
                backend: "codex".into(),
                author: Some("fixture-author#high".into()),
                ..UnroutedRequest::default()
            },
            UnroutedCause::Absent,
        )
        .unwrap();
        let review = route.review.as_ref().unwrap();
        assert_eq!(review["independence"], "unassessed");
        assert_eq!(review["author"], "fixture-author#high");
        assert!(review["reason"]
            .as_str()
            .unwrap()
            .contains("agent-routing is not on PATH"));
    }

    /// A routing answer that leaves out part of the route is data that does
    /// not parse, never an unrouted route.
    #[test]
    fn a_routing_answer_missing_its_model_is_refused() {
        let error = parse_route(
            r#"{"backend":"codex","effort":"low","profile":"extract","provider":"p","route_version":"v","stability":"stable"}"#,
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("no model"), "{error:#}");
        let unrouted_claim = parse_route(
            r#"{"backend":"codex","profile":"extract","selection_kind":"unrouted","unrouted":{"cause":"off"}}"#,
        );
        assert!(
            unrouted_claim.is_err(),
            "a resolver cannot answer an unrouted route"
        );
    }
}

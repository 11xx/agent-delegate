//! What delegated runs consumed, as their backend sessions recorded it.
//!
//! A run's consumption is measured in its backend session, read whole through
//! tapes. Several runs can execute in one session, since a resume continues
//! its parent's, so a measurement belongs to that session — its scope — and is
//! never presented as one run's own. Fleet totals union sessions, so a session
//! counts once however many selected runs executed in it, and they sum only
//! within one harness: raw token categories are not comparable across
//! harnesses. A dollar figure a harness wrote is a harness-calculated estimate
//! of unknown pricing basis; where none was written, money is absent.

use std::collections::{BTreeMap, BTreeSet};

use agent_tapes_core::model::{
    Accounting, AccountingBasis, AccountingCoverage, Cost, ModelObservationStatus, Tokens,
};
use agent_tapes_core::usage::UsageView;
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::exchange::Stores;
use crate::store::{ExitRecord, RunMeta, RunMode, RunPaths, RunStore};

pub const FLEET_USAGE_SCHEMA: &str = "agent-delegate-usage/1";

const HARNESS_ESTIMATE: &str = "harness-calculated-estimate";

/// How far a measurement can be taken as the scope's consumption. `final`
/// means every run of the scope exited; a scope with a run still live, or one
/// that was cancelled, lost or never launched, is `partial` at its frontier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Observation {
    Final,
    Partial,
    Unavailable,
}

impl Observation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Final => "final",
            Self::Partial => "partial",
            Self::Unavailable => "unavailable",
        }
    }
}

/// One run's usage: the measurement of the backend session it executed in.
#[derive(Clone, Debug, Serialize)]
pub struct RunUsage {
    pub observation: Observation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub harness: String,
    pub session_id: Option<String>,
    pub scope: Scope,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub measurement: Option<Measurement>,
}

impl RunUsage {
    /// The usage of a run whose store could not be read.
    pub fn unreadable(meta: &RunMeta, reason: String) -> Self {
        Self {
            observation: Observation::Unavailable,
            reason: Some(reason),
            harness: meta.backend.clone(),
            session_id: meta.session_id.clone(),
            scope: Scope {
                kind: "backend-session",
                runs: Vec::new(),
                shared: false,
                forked: meta.mode == RunMode::Fork,
            },
            measurement: None,
        }
    }
}

/// The measurement scope and every retained run that executed in it, in
/// dispatch order. A shared scope's figures are the session's, not any one
/// run's. A forked session's recording can repeat the consumption of the
/// session it branched from, so its figures may overlap that session's.
#[derive(Clone, Debug, Serialize)]
pub struct Scope {
    pub kind: &'static str,
    pub runs: Vec<String>,
    pub shared: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub forked: bool,
}

/// One backend session's consumption as tapes read it, with tapes' basis and
/// coverage beside the counters.
#[derive(Clone, Debug, Serialize)]
pub struct Measurement {
    pub source: &'static str,
    pub schema: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accounting: Option<Accounting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Tokens>,
    pub models: Vec<ServedModel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_observation: Option<ModelObservationStatus>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub money: Vec<Money>,
    pub frontier: Frontier,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// A model the session's requests were served by, with what the harness
/// attributed to it.
#[derive(Clone, Debug, Serialize)]
pub struct ServedModel {
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Tokens>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub money: Option<Money>,
}

/// A monetary value with its kind and basis. Only harness-written dollar
/// figures reach this view, and they are estimates the harness calculated.
#[derive(Clone, Debug, Serialize)]
pub struct Money {
    pub kind: &'static str,
    pub currency: &'static str,
    pub amount: f64,
    pub pricing_basis: &'static str,
    pub source: String,
    pub scope: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage: Option<AccountingCoverage>,
    pub precision: &'static str,
}

/// Where the read stopped: the source length it observed and when.
#[derive(Clone, Debug, Serialize)]
pub struct Frontier {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_activity_at: Option<DateTime<Utc>>,
}

/// A retained run as usage reads it.
#[derive(Clone, Debug)]
pub struct RetainedRun {
    pub handle: String,
    pub meta: RunMeta,
    pub exit: Option<ExitRecord>,
}

impl RetainedRun {
    fn scope_key(&self) -> Option<(String, String)> {
        self.meta
            .session_id
            .as_ref()
            .map(|session| (self.meta.backend.clone(), session.clone()))
    }

    fn exited(&self) -> bool {
        self.exit
            .as_ref()
            .is_some_and(|exit| matches!(exit.kind.as_deref(), None | Some("exited")))
    }
}

/// Every retained run in dispatch order. Unreadable metadata refuses the read
/// because its relationship to the requested sessions cannot be established.
pub fn retained_runs(store: &RunStore) -> Result<Vec<RetainedRun>> {
    let mut runs = Vec::new();
    for paths in store
        .list_paths()
        .map_err(|_| anyhow::anyhow!("run-store-unreadable"))?
    {
        let meta = paths
            .read_meta()
            .map_err(|_| anyhow::anyhow!("metadata-unreadable: run {}", paths.handle))?;
        runs.push(RetainedRun {
            handle: paths.handle.clone(),
            exit: paths.read_exit().ok().flatten(),
            meta,
        });
    }
    runs.sort_by(|left, right| {
        (left.meta.start_timestamp, &left.handle).cmp(&(right.meta.start_timestamp, &right.handle))
    });
    Ok(runs)
}

/// A finished run's usage; nothing while the run is live. A store that
/// cannot be read yields an `unavailable` usage naming why.
pub fn run_usage(paths: &RunPaths) -> Option<RunUsage> {
    run_usage_with(&Stores::from_env(), paths)
}

/// [`run_usage`] read through the given session stores.
pub fn run_usage_with(stores: &Stores, paths: &RunPaths) -> Option<RunUsage> {
    let exit = match paths.read_exit() {
        Ok(Some(exit)) => exit,
        Ok(None) => return None,
        Err(error) => {
            return paths
                .read_meta()
                .ok()
                .map(|meta| RunUsage::unreadable(&meta, format!("{error:#}")))
        }
    };
    let meta = paths.read_meta().ok()?;
    let retained = paths
        .dir
        .parent()
        .and_then(std::path::Path::parent)
        .map(|root| retained_runs(&RunStore::new(root)))
        .transpose();
    let retained = match retained {
        Ok(retained) => retained.unwrap_or_default(),
        Err(error) => return Some(RunUsage::unreadable(&meta, format!("{error:#}"))),
    };
    let this = RetainedRun {
        handle: paths.handle.clone(),
        exit: Some(exit),
        meta,
    };
    let peers = scope_runs(&retained, &this);
    Some(measure(stores, &this, &peers))
}

/// The runs sharing `run`'s backend session, itself included.
fn scope_runs<'a>(retained: &'a [RetainedRun], run: &'a RetainedRun) -> Vec<&'a RetainedRun> {
    let Some(key) = run.scope_key() else {
        return vec![run];
    };
    let mut peers: Vec<_> = retained
        .iter()
        .filter(|other| other.handle != run.handle && other.scope_key().as_ref() == Some(&key))
        .collect();
    peers.push(run);
    peers.sort_by(|left, right| {
        (left.meta.start_timestamp, &left.handle).cmp(&(right.meta.start_timestamp, &right.handle))
    });
    peers
}

fn measure(stores: &Stores, run: &RetainedRun, peers: &[&RetainedRun]) -> RunUsage {
    let scope = Scope {
        kind: "backend-session",
        runs: peers.iter().map(|peer| peer.handle.clone()).collect(),
        shared: peers.len() > 1,
        forked: peers.iter().any(|peer| peer.meta.mode == RunMode::Fork),
    };
    let unavailable = |reason: String| RunUsage {
        observation: Observation::Unavailable,
        reason: Some(reason),
        harness: run.meta.backend.clone(),
        session_id: run.meta.session_id.clone(),
        scope: scope.clone(),
        measurement: None,
    };
    if run.meta.session_id.is_none() {
        return unavailable("no backend session was recorded for this run".to_owned());
    }
    match stores.run_usage(&run.meta) {
        Ok(view) => RunUsage {
            observation: if peers.iter().all(|peer| peer.exited()) {
                Observation::Final
            } else {
                Observation::Partial
            },
            reason: None,
            harness: run.meta.backend.clone(),
            session_id: run.meta.session_id.clone(),
            scope,
            measurement: Some(measurement(&run.meta.backend, view)),
        },
        Err(error) => unavailable(format!("backend session unreadable: {error:#}")),
    }
}

fn measurement(harness: &str, view: UsageView) -> Measurement {
    let coverage = view
        .accounting
        .as_ref()
        .map(|accounting| accounting.coverage);
    let money = |cost: &Option<Cost>, scope: &'static str| {
        cost.as_ref().map(|cost| Money {
            kind: HARNESS_ESTIMATE,
            currency: "USD",
            amount: cost.usd,
            pricing_basis: "unknown",
            source: format!("{harness} recording"),
            scope,
            coverage,
            precision: "as-recorded",
        })
    };
    let models = match &view.by_model {
        Some(by_model) => by_model
            .iter()
            .map(|model| ServedModel {
                model: model.model.clone(),
                variant: model.variant.clone(),
                tokens: model.tokens.clone(),
                request_count: model.request_count,
                money: money(&model.cost, "served-model"),
            })
            .collect(),
        None => view
            .session
            .model
            .iter()
            .map(|model| ServedModel {
                model: model.id.clone(),
                variant: model.variant.clone(),
                tokens: None,
                request_count: None,
                money: None,
            })
            .collect(),
    };
    Measurement {
        source: "tapes",
        schema: view.schema,
        money: money(&view.cost, "backend-session").into_iter().collect(),
        accounting: view.accounting,
        tokens: view.tokens,
        models,
        model_observation: view.session.model_observation,
        frontier: Frontier {
            source_length: view.read.as_ref().map(|read| read.source_length),
            observed_at: view.read.as_ref().map(|read| read.observed_at),
            last_activity_at: view.session.last_activity_at,
        },
        truncated: view.truncated,
        notes: view.notes,
    }
}

/// One line for human status and completion notices.
pub fn render_run_usage(usage: &RunUsage) -> String {
    let Some(measurement) = &usage.measurement else {
        return format!(
            "usage: {} ({})",
            usage.observation.as_str(),
            usage.reason.as_deref().unwrap_or("no measurement")
        );
    };
    let mut parts = vec![usage.observation.as_str().to_owned()];
    let session = usage.session_id.as_deref().unwrap_or("unknown session");
    parts.push(if usage.scope.shared {
        format!(
            "{} session {session}, backend session shared by {} runs ({}); whole-session figure",
            usage.harness,
            usage.scope.runs.len(),
            usage.scope.runs.join(", ")
        )
    } else {
        format!("{} session {session}", usage.harness)
    });
    if usage.scope.forked {
        parts.push("forked session; may repeat its origin's consumption".to_owned());
    }
    parts.push(accounting_label(measurement.accounting.as_ref()));
    if let Some(tokens) = render_tokens(measurement.tokens.as_ref()) {
        parts.push(tokens);
    }
    if !measurement.models.is_empty() {
        parts.push(format!(
            "models {}",
            measurement
                .models
                .iter()
                .map(|model| match &model.variant {
                    Some(variant) => format!("{}#{variant}", model.model),
                    None => model.model.clone(),
                })
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    for money in &measurement.money {
        parts.push(format!(
            "harness-calculated estimate {} {}",
            money.currency, money.amount
        ));
    }
    if measurement.truncated {
        parts.push("truncated read".to_owned());
    }
    format!("usage: {}", parts.join(" · "))
}

fn accounting_label(accounting: Option<&Accounting>) -> String {
    match accounting {
        Some(accounting) => format!(
            "{}/{}",
            match accounting.basis {
                AccountingBasis::RecordedTotal => "recorded-total",
                AccountingBasis::SummedRequests => "summed-requests",
            },
            coverage_label(accounting.coverage)
        ),
        None => "no accounting recorded".to_owned(),
    }
}

const fn coverage_label(coverage: AccountingCoverage) -> &'static str {
    match coverage {
        AccountingCoverage::Session => "session",
        AccountingCoverage::ReadWindow => "read-window",
        AccountingCoverage::SinceReset => "since-reset",
    }
}

fn render_tokens(tokens: Option<&Tokens>) -> Option<String> {
    let tokens = tokens?;
    let parts: Vec<_> = [
        ("input", tokens.input),
        ("output", tokens.output),
        ("reasoning", tokens.reasoning),
        ("cache_read", tokens.cache_read),
        ("cache_write", tokens.cache_write),
    ]
    .into_iter()
    .filter_map(|(name, value)| value.map(|value| format!("{name} {value}")))
    .collect();
    (!parts.is_empty()).then(|| parts.join(" "))
}

/// The dimension a fleet view groups its runs by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum GroupBy {
    Label,
    Change,
}

impl GroupBy {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Label => "label",
            Self::Change => "change",
        }
    }

    fn of(self, run: &RetainedRun) -> Option<String> {
        match self {
            Self::Label => Some(run.meta.label.clone()),
            Self::Change => run.meta.arc.as_ref().and_then(|arc| arc.change.clone()),
        }
    }
}

/// The query that chose a fleet view's runs, restated so a total can be
/// audited against the store it came from.
#[derive(Clone, Debug, Default, Serialize)]
pub struct FleetSelection {
    pub label: Option<String>,
    pub change: Option<String>,
    pub journal: Option<String>,
    pub caller_session: Option<String>,
    /// Runs still live or ended inside the window; absent selects every run.
    pub window: Option<Window>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Window {
    pub since: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

/// Selected runs' usage, unioned by backend session and totalled per harness.
#[derive(Clone, Debug, Serialize)]
pub struct FleetUsage {
    pub schema: &'static str,
    pub selection: FleetSelection,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub by: Option<GroupBy>,
    pub groups: Vec<FleetGroup>,
    /// The union of every selected session, one total per harness. It is not
    /// the sum of `groups`, which may share sessions.
    pub totals: Vec<HarnessTotal>,
    pub sessions: Vec<SessionUsage>,
    pub unmeasured: Vec<Unmeasured>,
}

#[derive(Clone, Debug, Serialize)]
pub struct FleetGroup {
    pub by: GroupBy,
    pub key: Option<String>,
    pub runs: Vec<String>,
    pub totals: Vec<HarnessTotal>,
}

/// One harness's sessions summed per token category. A category sums over
/// the sessions that recorded it, which `counted` names; `complete` is false
/// whenever a selected run's consumption is missing, partial, windowed or may
/// overlap another session's.
#[derive(Clone, Debug, Serialize)]
pub struct HarnessTotal {
    pub harness: String,
    pub sessions: usize,
    pub runs: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Tokens>,
    pub counted: Counted,
    pub coverage: CoverageCounts,
    pub complete: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub money: Vec<MoneyTotal>,
    pub models: Vec<ModelKey>,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Counted {
    pub input: usize,
    pub output: usize,
    pub reasoning: usize,
    pub cache_read: usize,
    pub cache_write: usize,
}

/// Sessions by what their counters cover, and selected runs nothing measured.
/// `forked` counts sessions branched from another, whose recording can carry
/// the parent's consumption again until tapes reconciles session families.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct CoverageCounts {
    pub session: usize,
    pub read_window: usize,
    pub since_reset: usize,
    pub no_accounting: usize,
    pub partial: usize,
    pub forked: usize,
    pub unmeasured_runs: usize,
}

/// Harness-calculated estimates summed within their kind and currency over
/// the sessions that carried one.
#[derive(Clone, Debug, Serialize)]
pub struct MoneyTotal {
    pub kind: &'static str,
    pub currency: &'static str,
    pub amount: f64,
    pub pricing_basis: &'static str,
    pub sessions: usize,
    pub complete: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct ModelKey {
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

/// One backend session in the union: the selected runs that executed in it,
/// and its measurement.
#[derive(Clone, Debug, Serialize)]
pub struct SessionUsage {
    pub harness: String,
    pub session_id: String,
    pub runs: Vec<String>,
    #[serde(flatten)]
    pub usage: RunUsageBody,
}

#[derive(Clone, Debug, Serialize)]
pub struct RunUsageBody {
    pub observation: Observation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub scope: Scope,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub measurement: Option<Measurement>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Unmeasured {
    pub handle: String,
    pub harness: String,
    pub reason: String,
}

/// Total the selected runs' usage. Each backend session is read once and
/// counted once, whichever selected runs and groups share it.
pub fn fleet_usage(
    retained: &[RetainedRun],
    selected: &[&RetainedRun],
    selection: FleetSelection,
    by: Option<GroupBy>,
) -> FleetUsage {
    fleet_usage_with(&Stores::from_env(), retained, selected, selection, by)
}

fn fleet_usage_with(
    stores: &Stores,
    retained: &[RetainedRun],
    selected: &[&RetainedRun],
    selection: FleetSelection,
    by: Option<GroupBy>,
) -> FleetUsage {
    let mut selected = selected.to_vec();
    selected.sort_by(|left, right| {
        (left.meta.start_timestamp, &left.handle).cmp(&(right.meta.start_timestamp, &right.handle))
    });
    let selected = selected.as_slice();
    let mut sessions: BTreeMap<(String, String), SessionUsage> = BTreeMap::new();
    let mut unmeasured = Vec::new();
    for run in selected {
        let Some(key) = run.scope_key() else {
            unmeasured.push(Unmeasured {
                handle: run.handle.clone(),
                harness: run.meta.backend.clone(),
                reason: "no backend session was recorded for this run".to_owned(),
            });
            continue;
        };
        if let Some(session) = sessions.get_mut(&key) {
            session.runs.push(run.handle.clone());
            continue;
        }
        let peers = scope_runs(retained, run);
        let usage = measure(stores, run, &peers);
        if let Some(reason) = usage.reason.clone().filter(|_| usage.measurement.is_none()) {
            unmeasured.push(Unmeasured {
                handle: run.handle.clone(),
                harness: run.meta.backend.clone(),
                reason,
            });
        }
        sessions.insert(
            key.clone(),
            SessionUsage {
                harness: key.0,
                session_id: key.1,
                runs: vec![run.handle.clone()],
                usage: RunUsageBody {
                    observation: usage.observation,
                    reason: usage.reason,
                    scope: usage.scope,
                    measurement: usage.measurement,
                },
            },
        );
    }
    // A later selected run of an unreadable session is unmeasured too.
    for session in sessions.values() {
        if session.usage.measurement.is_none() {
            for handle in session.runs.iter().skip(1) {
                unmeasured.push(Unmeasured {
                    handle: handle.clone(),
                    harness: session.harness.clone(),
                    reason: session.usage.reason.clone().unwrap_or_default(),
                });
            }
        }
    }

    let totals = harness_totals(selected, &sessions, &unmeasured);
    let groups = by
        .map(|by| {
            let mut keys: BTreeMap<Option<String>, Vec<&RetainedRun>> = BTreeMap::new();
            for run in selected {
                keys.entry(by.of(run)).or_default().push(run);
            }
            keys.into_iter()
                .map(|(key, runs)| FleetGroup {
                    by,
                    key,
                    runs: runs.iter().map(|run| run.handle.clone()).collect(),
                    totals: harness_totals(&runs, &sessions, &unmeasured),
                })
                .collect()
        })
        .unwrap_or_default();
    FleetUsage {
        schema: FLEET_USAGE_SCHEMA,
        selection,
        by,
        groups,
        totals,
        sessions: sessions.into_values().collect(),
        unmeasured,
    }
}

#[derive(Default)]
struct Sum {
    total: u64,
    counted: usize,
}

impl Sum {
    fn add(&mut self, value: Option<u64>) {
        if let Some(value) = value {
            self.total = self.total.saturating_add(value);
            self.counted += 1;
        }
    }

    fn get(&self) -> Option<u64> {
        (self.counted > 0).then_some(self.total)
    }
}

#[derive(Default)]
struct HarnessSum {
    sessions: usize,
    runs: usize,
    input: Sum,
    output: Sum,
    reasoning: Sum,
    cache_read: Sum,
    cache_write: Sum,
    coverage: CoverageCounts,
    money: f64,
    money_sessions: usize,
    models: BTreeSet<ModelKey>,
}

/// Per-harness totals over the union of `runs`' sessions.
fn harness_totals(
    runs: &[&RetainedRun],
    sessions: &BTreeMap<(String, String), SessionUsage>,
    unmeasured: &[Unmeasured],
) -> Vec<HarnessTotal> {
    let mut sums: BTreeMap<String, HarnessSum> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for run in runs {
        let sum = sums.entry(run.meta.backend.clone()).or_default();
        sum.runs += 1;
        if unmeasured.iter().any(|entry| entry.handle == run.handle) {
            sum.coverage.unmeasured_runs += 1;
            continue;
        }
        let Some(key) = run.scope_key() else {
            continue;
        };
        if !seen.insert(key.clone()) {
            continue;
        }
        let Some(session) = sessions.get(&key) else {
            continue;
        };
        let Some(measurement) = &session.usage.measurement else {
            continue;
        };
        sum.sessions += 1;
        if session.usage.scope.forked {
            sum.coverage.forked += 1;
        }
        if session.usage.observation == Observation::Partial {
            sum.coverage.partial += 1;
        }
        match measurement
            .accounting
            .as_ref()
            .map(|accounting| accounting.coverage)
        {
            None => sum.coverage.no_accounting += 1,
            Some(AccountingCoverage::Session) => sum.coverage.session += 1,
            Some(AccountingCoverage::ReadWindow) => sum.coverage.read_window += 1,
            Some(AccountingCoverage::SinceReset) => sum.coverage.since_reset += 1,
        }
        if let Some(tokens) = &measurement.tokens {
            sum.input.add(tokens.input);
            sum.output.add(tokens.output);
            sum.reasoning.add(tokens.reasoning);
            sum.cache_read.add(tokens.cache_read);
            sum.cache_write.add(tokens.cache_write);
        }
        for money in &measurement.money {
            sum.money += money.amount;
            sum.money_sessions += 1;
        }
        for model in &measurement.models {
            sum.models.insert(ModelKey {
                model: model.model.clone(),
                variant: model.variant.clone(),
            });
        }
    }
    sums.into_iter()
        .map(|(harness, sum)| {
            let coverage = sum.coverage;
            let complete = coverage.read_window == 0
                && coverage.since_reset == 0
                && coverage.no_accounting == 0
                && coverage.partial == 0
                && coverage.forked == 0
                && coverage.unmeasured_runs == 0;
            let tokens = Tokens {
                input: sum.input.get(),
                output: sum.output.get(),
                reasoning: sum.reasoning.get(),
                cache_read: sum.cache_read.get(),
                cache_write: sum.cache_write.get(),
            };
            let any_tokens = sum.input.counted
                + sum.output.counted
                + sum.reasoning.counted
                + sum.cache_read.counted
                + sum.cache_write.counted
                > 0;
            HarnessTotal {
                counted: Counted {
                    input: sum.input.counted,
                    output: sum.output.counted,
                    reasoning: sum.reasoning.counted,
                    cache_read: sum.cache_read.counted,
                    cache_write: sum.cache_write.counted,
                },
                tokens: any_tokens.then_some(tokens),
                money: (sum.money_sessions > 0)
                    .then_some(MoneyTotal {
                        kind: HARNESS_ESTIMATE,
                        currency: "USD",
                        amount: sum.money,
                        pricing_basis: "unknown",
                        sessions: sum.money_sessions,
                        complete: complete && sum.money_sessions == sum.sessions,
                    })
                    .into_iter()
                    .collect(),
                harness,
                sessions: sum.sessions,
                runs: sum.runs,
                coverage,
                complete,
                models: sum.models.into_iter().collect(),
            }
        })
        .collect()
}

/// The fleet view as text: one line per harness total, overall and per group.
pub fn render_fleet_usage(fleet: &FleetUsage) -> String {
    let runs: usize = fleet.totals.iter().map(|total| total.runs).sum();
    let mut text = format!(
        "usage: {runs} runs over {} backend sessions, each session counted once{}\n",
        fleet.sessions.len(),
        match &fleet.selection.window {
            Some(window) => format!(
                "; runs live or ended since {}",
                window
                    .since
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ),
            None => String::new(),
        }
    );
    for total in &fleet.totals {
        text.push_str(&render_total(total, ""));
    }
    for group in &fleet.groups {
        text.push_str(&format!(
            "{} {}:\n",
            group.by.as_str(),
            group.key.as_deref().unwrap_or("(none)")
        ));
        for total in &group.totals {
            text.push_str(&render_total(total, "  "));
        }
    }
    for entry in &fleet.unmeasured {
        text.push_str(&format!(
            "unmeasured: {} ({}): {}\n",
            entry.handle, entry.harness, entry.reason
        ));
    }
    text
}

fn render_total(total: &HarnessTotal, indent: &str) -> String {
    let mut parts = vec![format!(
        "{}: {} session{}, {} run{}",
        total.harness,
        total.sessions,
        if total.sessions == 1 { "" } else { "s" },
        total.runs,
        if total.runs == 1 { "" } else { "s" }
    )];
    if let Some(tokens) = render_tokens(total.tokens.as_ref()) {
        parts.push(tokens);
    }
    for money in &total.money {
        parts.push(format!(
            "harness-calculated estimate {} {}{}",
            money.currency,
            money.amount,
            if money.complete {
                ""
            } else {
                " (known subtotal)"
            }
        ));
    }
    parts.push(if total.complete {
        "complete".to_owned()
    } else {
        "incomplete".to_owned()
    });
    format!("{indent}{}\n", parts.join(" · "))
}

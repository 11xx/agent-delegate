//! What delegated runs consumed, as their backend sessions recorded it.
//!
//! A run's consumption is measured in its backend session, read whole through
//! tapes. Several runs can execute in one session, since a resume continues
//! its parent's, so the session's measurement belongs to that session — its
//! scope — and is never presented as one run's own. A shared session is also
//! divided, in the same read, into each run's own span, from its start to its
//! terminal record; the spans and their remainder conserve the session within
//! the spans' accounting basis. Fleet totals count a session once: an unshared
//! session whole, a shared one by its selected runs' spans. Figures are
//! partitioned by harness and accounting basis. Sessions tapes relates by fork
//! lineage or shared ids form overlap groups, whose union has bounds rather
//! than an exact sum; sessions no evidence relates add as disjoint, which is
//! inferred from absent copy evidence. A dollar figure a harness wrote is a
//! harness-calculated estimate of unknown pricing basis; where none was
//! written, money is absent. A list-price estimate from the caller's price
//! table sits beside it.

use std::collections::{BTreeMap, BTreeSet};

use std::path::Path;
use std::sync::OnceLock;

use agent_tapes_core::consumption_union::UnionWithheld;
use agent_tapes_core::measurement::{MeasurementCompleteness, MeasurementReason};
use agent_tapes_core::model::{
    Accounting, AccountingBasis, AccountingCoverage, Cost, CostCoverage, DisjointTokens,
    ModelObservationStatus, Session, TokenConvention, Tokens, SUMMED_CATEGORIES,
};
use agent_tapes_core::overlap::{
    CopyEvidence, Disjointness, RelatedSessions, RelatedUnion, UsageOverlap,
};
use agent_tapes_core::pricing::{ListPriceEstimate, PriceLookup, PriceTable, PricedModel};
use agent_tapes_core::span::{SpanBounds, SpanPlacement};
use agent_tapes_core::usage::{
    ConsumptionEvents, MeasurementCoverage, ObservationBasis, SpanUsage, UsageView,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::exchange::Stores;
use crate::store::{ExitRecord, RunMeta, RunMode, RunPaths, RunStore};

pub const FLEET_USAGE_SCHEMA: &str = "agent-delegate-usage/3";

/// A run's span is unestablished without a terminal record to end it.
const RUN_END_UNESTABLISHED: &str = "run-end-unestablished";
/// A terminal record earlier than the run's start bounds no span.
const RUN_BOUNDS_INVERTED: &str = "run-boundaries-inverted";
/// Runs whose spans intersect would count the shared requests twice.
const RUN_SPANS_OVERLAP: &str = "run-spans-overlap";
/// The session's reader could not divide the recording into spans.
const SPANS_UNREADABLE: &str = "session-spans-unreadable";

static PRICES: OnceLock<Option<PriceTable>> = OnceLock::new();

/// Load the price table that list-price estimates use: `named` (`--prices`),
/// then the file `TAPES_PRICES` names, then tapes' configured table merged
/// over its fetched one. A named or environment table that is missing or
/// invalid refuses; an invalid configured table, and what the lookup set
/// aside, are reported on stderr, and an invalid configured table leaves
/// estimates absent.
pub fn load_prices(named: Option<&Path>) -> Result<()> {
    let table = lookup_prices(named)?;
    let _ = PRICES.set(table);
    Ok(())
}

fn lookup_prices(named: Option<&Path>) -> Result<Option<PriceTable>> {
    let lookup = agent_tapes_core::pricing::lookup(named)?;
    for warning in &lookup.warnings {
        eprintln!("warning: {warning}");
    }
    Ok(match lookup.found {
        PriceLookup::Loaded(loaded) => Some(loaded.table),
        PriceLookup::Absent => None,
        PriceLookup::ConfigInvalid { path, error } => {
            eprintln!(
                "warning: the configured price table {} is not used, so no list-price estimate is given: {error}",
                path.display()
            );
            None
        }
    })
}

/// The loaded price table, looked up from the environment on first use when
/// no command loaded one. A table that cannot be used there leaves estimates
/// absent rather than withholding the usage it would price.
fn prices() -> Option<&'static PriceTable> {
    PRICES
        .get_or_init(|| {
            lookup_prices(None).unwrap_or_else(|error| {
                eprintln!("warning: no list-price estimate is given: {error:#}");
                None
            })
        })
        .as_ref()
}

/// tapes names every cost it reads a harness-calculated estimate; this is
/// the kind assumed only if its serialized cost ever omits one.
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

/// Whether a written price is usable, absent/unsupported, or a zero beside
/// positive usage whose price has not been established.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum MoneyStatus {
    Measured,
    Unmeasured,
    Unpriced,
}

impl MoneyStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Measured => "measured",
            Self::Unmeasured => "unmeasured",
            Self::Unpriced => "unpriced",
        }
    }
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
    /// The backend session's measurement, whichever runs executed in it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub measurement: Option<Measurement>,
    /// This run's own span of a shared session.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_span: Option<RunSpan>,
    /// Why a shared session's run has no `run_span`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_span_reason: Option<&'static str>,
    /// The shared session divided among its runs' spans.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub split: Option<SessionSplit>,
}

/// One run's own share of a session: the session's requests recorded from
/// the run's start to its terminal record, `[from, to)`.
#[derive(Clone, Debug, Serialize)]
pub struct RunSpan {
    pub handle: String,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub requests: usize,
    pub measurement: Measurement,
}

/// A figure of a split session with the requests it holds.
#[derive(Clone, Debug, Serialize)]
pub struct SpanFigure {
    pub requests: usize,
    pub measurement: Measurement,
}

/// A session divided among runs' spans in one read. `spans` and `remainder`,
/// the requests no span holds, conserve `session`: the whole session in the
/// spans' accounting basis, which can differ from the session measurement's.
/// `unsplit` names the session's runs whose spans are unestablished, whose
/// consumption the remainder holds.
#[derive(Clone, Debug, Serialize)]
pub struct SessionSplit {
    pub schema: &'static str,
    pub spans: Vec<RunSpan>,
    pub remainder: SpanFigure,
    pub session: SpanFigure,
    #[serde(skip_serializing_if = "is_zero")]
    pub overlapped: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unsplit: Vec<Unsplit>,
    /// `span-reader-note` when the reader explained how it divides the
    /// recording, such as which recorded totals no span can hold.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// A run of a split session without an established span, and why.
#[derive(Clone, Debug, Serialize)]
pub struct Unsplit {
    pub handle: String,
    pub reason: &'static str,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(value: &usize) -> bool {
    *value == 0
}

impl RunUsage {
    /// The usage of a run whose store could not be read.
    pub fn unreadable(meta: &RunMeta, reason: String) -> Self {
        Self {
            observation: Observation::Unavailable,
            reason: Some(match reason.as_str() {
                "exit-unreadable" | "retained-metadata-unreadable" => reason,
                _ => "source-unreadable".to_owned(),
            }),
            harness: meta.backend.clone(),
            session_id: meta.session_id.clone(),
            scope: Scope {
                kind: "backend-session",
                runs: Vec::new(),
                shared: false,
                forked: meta.mode == RunMode::Fork,
                membership_incomplete: false,
                unmeasured: Vec::new(),
                notes: Vec::new(),
            },
            measurement: None,
            run_span: None,
            run_span_reason: None,
            split: None,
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
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub membership_incomplete: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unmeasured: Vec<Unmeasured>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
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
    pub counters: Counters,
    /// The same counters in categories no token belongs to twice, which add
    /// across harnesses; absent where the harness's convention is unestablished.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disjoint: Option<SessionDisjoint>,
    /// The reason labels tapes records against each counter it does not
    /// count completely; a counter absent here has none.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub incomplete: BTreeMap<String, Vec<&'static str>>,
    pub source_complete: bool,
    pub complete: bool,
    pub models: Vec<ServedModel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_observation: Option<ModelObservationStatus>,
    pub money_status: MoneyStatus,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub money: Vec<Money>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_coverage: Option<CostCoverage>,
    /// The figure priced by the caller's price table, beside any harness
    /// figure and never in its place.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub list_price_estimate: Option<ListPriceEstimate>,
    /// Which branch holds the events a retained-branches figure counted;
    /// served models and the lifecycle read the active branch alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumption_events: Option<ConsumptionEvents>,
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
    pub counters: Counters,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_count: Option<usize>,
    pub money_status: MoneyStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub money: Option<Money>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_coverage: Option<CostCoverage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub list_price_estimate: Option<ListPriceEstimate>,
}

/// A monetary value with the kind tapes names and its basis. Only
/// harness-written dollar figures reach this view, and they are estimates the
/// harness calculated. `complete` requires tapes' cost coverage to be
/// complete, so a priced total beside an unpriced component is a known subtotal.
#[derive(Clone, Debug, Serialize)]
pub struct Money {
    pub kind: String,
    pub currency: &'static str,
    pub amount: f64,
    pub complete: bool,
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
    pub read_error: Option<&'static str>,
}

/// Readable retained runs and the records whose selection cannot be established.
#[derive(Default)]
pub struct RetainedRuns {
    pub runs: Vec<RetainedRun>,
    pub unmeasured: Vec<Unmeasured>,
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

    /// The run's own span, from its start to its terminal record.
    fn span(&self) -> std::result::Result<Bounds, &'static str> {
        let end = self
            .exit
            .as_ref()
            .ok_or(RUN_END_UNESTABLISHED)?
            .end_timestamp;
        if end < self.meta.start_timestamp {
            return Err(RUN_BOUNDS_INVERTED);
        }
        Ok((self.meta.start_timestamp, end))
    }
}

/// A run's span: its start and its terminal record's end.
type Bounds = (DateTime<Utc>, DateTime<Utc>);

/// Which runs' spans divide a shared session. A run's own usage divides it
/// among every run of its scope and needs only its own span established; a
/// fleet divides it among its selected runs and needs every one of theirs.
enum Division<'a> {
    Run,
    Selected(&'a [&'a RetainedRun]),
}

/// Read every retained record, preserving unreadable records by handle and fixed
/// reason. Only a store that cannot be listed refuses the read.
pub fn retained_runs(store: &RunStore) -> Result<RetainedRuns> {
    let mut retained = RetainedRuns::default();
    for paths in store
        .list_paths()
        .map_err(|_| anyhow::anyhow!("run-store-unreadable"))?
    {
        let meta = match paths.read_meta() {
            Ok(meta) => meta,
            Err(_) => {
                retained.unmeasured.push(Unmeasured {
                    handle: paths.handle,
                    harness: None,
                    reason: "metadata-unreadable".to_owned(),
                });
                continue;
            }
        };
        let (exit, read_error) = match paths.read_exit_stored() {
            Ok(exit) => (exit, None),
            Err(_) => {
                retained.unmeasured.push(Unmeasured {
                    handle: paths.handle.clone(),
                    harness: Some(meta.backend.clone()),
                    reason: "exit-unreadable".to_owned(),
                });
                (None, Some("exit-unreadable"))
            }
        };
        retained.runs.push(RetainedRun {
            handle: paths.handle.clone(),
            exit,
            read_error,
            meta,
        });
    }
    retained.runs.sort_by(|left, right| {
        (left.meta.start_timestamp, &left.handle).cmp(&(right.meta.start_timestamp, &right.handle))
    });
    Ok(retained)
}

/// A finished run's backend-session usage; nothing while the run is live.
/// Unreadable peers qualify membership and lifecycle, independently of the
/// requested session's measurement.
pub fn run_usage(paths: &RunPaths) -> Option<RunUsage> {
    run_usage_with(&Stores::from_env(), paths)
}

/// [`run_usage`] read through the given session stores.
pub fn run_usage_with(stores: &Stores, paths: &RunPaths) -> Option<RunUsage> {
    let exit = match paths.read_exit_stored() {
        Ok(Some(exit)) => exit,
        Ok(None) => return None,
        Err(_) => {
            return paths
                .read_meta()
                .ok()
                .map(|meta| RunUsage::unreadable(&meta, "exit-unreadable".to_owned()))
        }
    };
    let meta = paths.read_meta().ok()?;
    let retained = paths
        .dir
        .parent()
        .and_then(std::path::Path::parent)
        .map(|root| retained_runs(&RunStore::new(root)))
        .transpose();
    let (retained, store_unreadable) = match retained {
        Ok(retained) => (retained.unwrap_or_default(), false),
        Err(_) => (RetainedRuns::default(), true),
    };
    let this = RetainedRun {
        handle: paths.handle.clone(),
        exit: Some(exit),
        read_error: None,
        meta,
    };
    let peers = scope_runs(&retained.runs, &this);
    let (mut usage, _) = measure(stores, &this, &peers, Division::Run);
    if store_unreadable {
        usage.scope.membership_incomplete = true;
        usage.scope.notes.push("peer-store-unreadable".to_owned());
    }
    for missing in &retained.unmeasured {
        let known = retained
            .runs
            .iter()
            .find(|run| run.handle == missing.handle);
        if known.is_some_and(|run| {
            run.meta.backend != this.meta.backend
                || run
                    .scope_key()
                    .is_some_and(|key| Some(key) != this.scope_key())
        }) {
            continue;
        }
        usage.scope.membership_incomplete |= known.is_none_or(|run| run.scope_key().is_none());
        usage.scope.unmeasured.push(missing.clone());
    }
    if usage.measurement.is_some() && (store_unreadable || !usage.scope.unmeasured.is_empty()) {
        usage.observation = Observation::Partial;
    }
    Some(usage)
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

fn measure(
    stores: &Stores,
    run: &RetainedRun,
    peers: &[&RetainedRun],
    division: Division<'_>,
) -> (RunUsage, Option<Session>) {
    let scope = Scope {
        kind: "backend-session",
        runs: peers.iter().map(|peer| peer.handle.clone()).collect(),
        shared: peers.len() > 1,
        forked: peers.iter().any(|peer| peer.meta.mode == RunMode::Fork),
        membership_incomplete: false,
        unmeasured: Vec::new(),
        notes: Vec::new(),
    };
    let unavailable = |reason: String| RunUsage {
        observation: Observation::Unavailable,
        reason: Some(reason),
        harness: run.meta.backend.clone(),
        session_id: run.meta.session_id.clone(),
        scope: scope.clone(),
        measurement: None,
        run_span: None,
        run_span_reason: None,
        split: None,
    };
    if run.meta.session_id.is_none() {
        return (
            unavailable("no backend session was recorded for this run".to_owned()),
            None,
        );
    }
    let (candidates, required): (&[&RetainedRun], &[&RetainedRun]) = match division {
        Division::Run => (peers, std::slice::from_ref(&run)),
        Division::Selected(selected) => (selected, selected),
    };
    let mut bounded = Vec::new();
    let mut unsplit = Vec::new();
    let mut refusal = None;
    if scope.shared {
        for candidate in candidates {
            match candidate.span() {
                Ok(span) => bounded.push((*candidate, span)),
                Err(reason) => unsplit.push(Unsplit {
                    handle: candidate.handle.clone(),
                    reason,
                }),
            }
        }
        refusal = unsplit
            .iter()
            .find(|entry| required.iter().any(|run| run.handle == entry.handle))
            .map(|entry| entry.reason);
        let mut ordered: Vec<_> = bounded.iter().map(|(_, span)| *span).collect();
        ordered.sort();
        if refusal.is_none() && ordered.windows(2).any(|pair| pair[1].0 < pair[0].1) {
            refusal = Some(RUN_SPANS_OVERLAP);
        }
        if refusal.is_some() {
            bounded.clear();
        }
    }
    let bounds: Vec<_> = bounded
        .iter()
        .map(|(_, (from, to))| SpanBounds::Time {
            from: Some(*from),
            to: Some(*to),
        })
        .collect();
    let read = match stores.run_usage(&run.meta, &bounds) {
        Ok(read) => read,
        Err(_) => return (unavailable("backend-session-unreadable".to_owned()), None),
    };
    let harness = run.meta.backend.as_str();
    let mut view = read.view;
    let table = prices();
    if let Some(table) = table {
        agent_tapes_core::pricing::price_view(&mut view, table);
    }
    let split = match read.spans {
        Some(Ok(mut spans)) => {
            if let Some(table) = table {
                agent_tapes_core::pricing::price_spans(&mut spans, table);
            }
            Some(split_session(
                harness,
                spans,
                &view.notes,
                &bounded,
                unsplit,
            ))
        }
        Some(Err(_)) => {
            refusal = Some(SPANS_UNREADABLE);
            None
        }
        None => None,
    };
    let run_span = match division {
        Division::Run => split.as_ref().and_then(|split| {
            split
                .spans
                .iter()
                .find(|span| span.handle == run.handle)
                .cloned()
        }),
        Division::Selected(_) => None,
    };
    let usage = RunUsage {
        observation: if peers.iter().all(|peer| peer.exited()) {
            Observation::Final
        } else {
            Observation::Partial
        },
        reason: None,
        harness: harness.to_owned(),
        session_id: run.meta.session_id.clone(),
        scope,
        measurement: Some(measurement(harness, view)),
        run_span,
        run_span_reason: refusal,
        split,
    };
    (usage, Some(read.recording))
}

/// A span read's figures as the runs whose spans they are. The notes tapes
/// adds to every figure of a span read, and that the session's own read does
/// not carry, describe how the reader divides the recording; what a figure
/// could not count is in its completeness, so they are reported once on the
/// split instead of qualifying each figure.
fn split_session(
    harness: &str,
    mut spans: SpanUsage,
    session_notes: &[String],
    bounded: &[(&RetainedRun, Bounds)],
    unsplit: Vec<Unsplit>,
) -> SessionSplit {
    let method: Vec<String> = spans
        .whole
        .notes
        .iter()
        .filter(|note| !session_notes.contains(note))
        .filter(|note| {
            spans
                .spans
                .iter()
                .chain([&spans.remainder])
                .all(|view| view.notes.contains(note))
        })
        .cloned()
        .collect();
    for view in spans
        .spans
        .iter_mut()
        .chain([&mut spans.remainder, &mut spans.whole])
    {
        view.notes.retain(|note| !method.contains(note));
    }
    let requests = |view: &UsageView| view.span.as_ref().map_or(0, |span| span.requests);
    let session_requests = spans
        .remainder
        .span
        .as_ref()
        .map_or(0, |span: &SpanPlacement| span.session_requests);
    SessionSplit {
        schema: spans.schema,
        remainder: SpanFigure {
            requests: requests(&spans.remainder),
            measurement: figure_measurement(harness, spans.remainder, "span-remainder"),
        },
        session: SpanFigure {
            requests: session_requests,
            measurement: figure_measurement(harness, spans.whole, "backend-session"),
        },
        spans: spans
            .spans
            .into_iter()
            .zip(bounded)
            .map(|(view, (run, (from, to)))| RunSpan {
                handle: run.handle.clone(),
                from: *from,
                to: *to,
                requests: requests(&view),
                measurement: figure_measurement(harness, view, "run-span"),
            })
            .collect(),
        overlapped: spans.overlapped,
        unsplit,
        notes: if method.is_empty() {
            Vec::new()
        } else {
            vec!["span-reader-note".to_owned()]
        },
    }
}

fn measurement(harness: &str, view: UsageView) -> Measurement {
    figure_measurement(harness, view, "backend-session")
}

/// One figure as usage reports it. `figure` names what the figure is the
/// consumption of: the backend session, a run's span, or the remainder no
/// span holds; a served model's share is never complete money.
fn figure_measurement(harness: &str, mut view: UsageView, figure: &'static str) -> Measurement {
    // A recording that retains branches reports its figure across all of them
    // as typed `consumption`; the view's own counters and notes describe only
    // the active branch, so the figure replaces them.
    let consumption = view.consumption.take();
    if let Some(consumption) = &consumption {
        view.accounting = Some(consumption.accounting.clone());
        view.tokens = consumption.tokens.clone();
        view.cost = consumption.cost.clone();
        view.cost_coverage = consumption.cost_coverage.clone();
        view.list_price_estimate = consumption.list_price_estimate.clone();
        view.notes.clear();
    }
    let coverage = view
        .accounting
        .as_ref()
        .map(|accounting| accounting.coverage);
    let mut notes: BTreeSet<String> = view
        .notes
        .iter()
        .map(|_| "source-accounting-note".to_owned())
        .collect();
    // The figure's own facts: the retained branches' when a recording keeps
    // any, otherwise the session's.
    let (completeness, event_coverage) = match &consumption {
        Some(consumption) => (
            consumption.measurement_completeness.clone(),
            consumption.measurement_coverage.clone(),
        ),
        None => (
            view.measurement_completeness.clone(),
            view.measurement_coverage.clone(),
        ),
    };
    if qualifies_the_read(&completeness) {
        notes.insert("source-consumption-incomplete".to_owned());
    }

    if view.truncated || !view.truncation.is_empty() {
        notes.insert("source-bounded".to_owned());
    }
    if view.read.as_ref().is_some_and(|read| !read.gaps.is_empty()) {
        notes.insert("source-read-gap".to_owned());
    }
    if completeness
        .iter()
        .any(|(_, reasons)| reasons.contains(&MeasurementReason::UnrecognizedUsage))
    {
        notes.insert("source-unrecognized-usage".to_owned());
    }
    if view.attribution.as_ref().is_some_and(|attribution| {
        !attribution.incomplete.is_empty() || !attribution.bounds.is_empty()
    }) {
        notes.insert("source-attribution-incomplete".to_owned());
    }
    let complete = notes.is_empty() && coverage == Some(AccountingCoverage::Session);
    if consumption
        .as_ref()
        .is_some_and(|c| c.events.other_branches > 0)
    {
        notes.insert("served-models-active-branch".to_owned());
    }
    if event_coverage.is_empty() {
        notes.insert("event-counter-coverage-unavailable".to_owned());
    }
    let money_basis_complete = !event_coverage.is_empty() && completeness.is_complete(&["cost"]);
    let model_requests = view.by_model.as_ref().is_some_and(|models| {
        models
            .iter()
            .any(|model| model.request_count.is_some_and(|count| count > 0))
    });
    let positive_model_usage = view.by_model.as_ref().is_some_and(|models| {
        models.iter().any(|model| {
            model.tokens.as_ref().is_some_and(nonzero_tokens)
                || model
                    .cost
                    .as_ref()
                    .is_some_and(|cost| cost.usd.is_finite() && cost.usd > 0.0)
        })
    });
    let model_zero_coverage = view.by_model.as_ref().is_none_or(|models| {
        !models.is_empty()
            && models
                .iter()
                .all(|model| model.tokens.as_ref().is_some_and(recorded_zero_tokens))
    });
    let money_status = classify_money(
        view.cost.as_ref(),
        view.cost_coverage.as_ref(),
        view.tokens.as_ref(),
        match &consumption {
            Some(consumption) => consumption.events.counted > 0,
            None => {
                model_zero_coverage
                    && (model_requests
                        || view.attribution.as_ref().is_some_and(|a| {
                            a.basis == ObservationBasis::UsageRecord && a.counted > 0
                        }))
            }
        },
        positive_model_usage,
    );
    if money_status == MoneyStatus::Unpriced
        || (view.cost.is_some() && money_status != MoneyStatus::Measured)
    {
        notes.insert(format!("money-{}", money_status.as_str()));
    }
    if money_status == MoneyStatus::Measured && !priced_completely(view.cost_coverage.as_ref()) {
        notes.insert("money-coverage-incomplete".to_owned());
    }
    let money = |cost: &Option<Cost>,
                 cost_coverage: Option<&CostCoverage>,
                 status: MoneyStatus,
                 scope: &'static str| {
        cost.as_ref()
            .filter(|_| status == MoneyStatus::Measured)
            .map(|cost| Money {
                kind: cost_kind(cost),
                currency: "USD",
                amount: cost.usd,
                complete: complete
                    && money_basis_complete
                    && scope != "served-model"
                    && priced_completely(cost_coverage),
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
            .map(|model| {
                let money_status = classify_money(
                    model.cost.as_ref(),
                    model.cost_coverage.as_ref(),
                    model.tokens.as_ref(),
                    model.request_count.is_some_and(|count| count > 0),
                    false,
                );
                ServedModel {
                    model: model.model.clone(),
                    variant: model.variant.clone(),
                    tokens: model.tokens.clone(),
                    counters: Counters::new(
                        model.tokens.as_ref(),
                        &model.measurement_coverage,
                        &model.measurement_completeness,
                        // A model's share of the retained branches is read
                        // from the active branch alone.
                        complete && consumption.is_none(),
                    ),
                    request_count: model.request_count,
                    money_status,
                    money: money(
                        &model.cost,
                        model.cost_coverage.as_ref(),
                        money_status,
                        "served-model",
                    ),
                    cost_coverage: model.cost_coverage.clone(),
                    list_price_estimate: model.list_price_estimate.clone(),
                }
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
                counters: Counters::new(
                    None,
                    &BTreeMap::new(),
                    &MeasurementCompleteness::default(),
                    false,
                ),
                request_count: None,
                money_status: MoneyStatus::Unmeasured,
                money: None,
                cost_coverage: None,
                list_price_estimate: None,
            })
            .collect(),
    };
    let counters = Counters::new(
        view.tokens.as_ref(),
        &event_coverage,
        &completeness,
        complete,
    );
    let session_money: Vec<_> = money(
        &view.cost,
        view.cost_coverage.as_ref(),
        money_status,
        figure,
    )
    .into_iter()
    .collect();
    let disjoint = match (&consumption, view.disjoint.as_ref()) {
        (Some(consumption), Some(native)) => consumption.tokens.as_ref().map(|tokens| {
            DisjointTokens::from_native(tokens, native.convention, None)
                .with_completeness(&consumption.measurement_completeness)
        }),
        (Some(_), None) => None,
        (None, native) => native.cloned(),
    }
    .map(|disjoint| SessionDisjoint::new(&disjoint, complete));
    let all_complete = counters.input.complete
        && counters.output.complete
        && counters.reasoning.complete
        && counters.cache_read.complete
        && counters.cache_write.complete
        && session_money.iter().any(|money| money.complete);
    Measurement {
        source: "tapes",
        schema: view.schema,
        money_status,
        money: session_money,
        cost_coverage: view.cost_coverage,
        list_price_estimate: view.list_price_estimate,
        consumption_events: consumption.map(|consumption| consumption.events),
        counters,
        disjoint,
        incomplete: incomplete_reasons(&completeness),
        source_complete: complete,
        complete: all_complete,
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
        notes: notes.into_iter().collect(),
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
    if usage.scope.membership_incomplete {
        parts.push("peer membership incomplete".to_owned());
    }
    parts.extend(usage.scope.notes.iter().cloned());
    for peer in &usage.scope.unmeasured {
        parts.push(format!("unmeasured peer {} ({})", peer.handle, peer.reason));
    }
    parts.extend(render_counters(&measurement.counters));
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
            "{} {} {} ({})",
            kind_label(&money.kind),
            money.currency,
            money.amount,
            if money.complete {
                "complete"
            } else {
                "known subtotal; incomplete"
            }
        ));
    }
    parts.extend(render_estimate(measurement.list_price_estimate.as_ref()));
    parts.extend(measurement.notes.iter().cloned());
    if measurement.money.is_empty() {
        parts.push(format!("money {}", measurement.money_status.as_str()));
    }
    if let Some(span) = &usage.run_span {
        parts.push(format!(
            "this run's own span {}..{}: {} requests",
            span.from.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            span.to.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            span.requests
        ));
        parts.extend(render_figure(&span.measurement));
    } else if let Some(split) = &usage.split {
        for span in &split.spans {
            parts.push(format!(
                "run {} own span: {} requests",
                span.handle, span.requests
            ));
            parts.extend(render_figure(&span.measurement));
        }
    }
    if let Some(split) = &usage.split {
        parts.push(format!(
            "{}: {} of {} session requests",
            if usage.run_span.is_some() {
                "outside every run's span"
            } else {
                "outside the selected runs' spans"
            },
            split.remainder.requests,
            split.session.requests
        ));
        for entry in &split.unsplit {
            parts.push(format!(
                "run {} span unestablished ({})",
                entry.handle, entry.reason
            ));
        }
    }
    if let Some(reason) = usage.run_span_reason {
        parts.push(format!(
            "own span unestablished ({reason}); session figure only"
        ));
    }
    format!("usage: {}", parts.join(" · "))
}

/// A span figure's basis, counters and list-price estimate.
fn render_figure(measurement: &Measurement) -> Vec<String> {
    let mut parts = vec![accounting_label(measurement.accounting.as_ref())];
    parts.extend(render_counters(&measurement.counters));
    parts.extend(render_estimate(measurement.list_price_estimate.as_ref()));
    parts
}

fn render_estimate(estimate: Option<&ListPriceEstimate>) -> Option<String> {
    let estimate = estimate?;
    let amount = match (estimate.amount, estimate.at_least, estimate.at_most) {
        (Some(amount), _, _) => format!("{amount}"),
        (_, Some(low), Some(high)) => format!("between {low} and {high}"),
        _ => "unestablished".to_owned(),
    };
    Some(format!(
        "list-price estimate {} {amount} ({})",
        estimate.currency,
        if estimate.is_complete() {
            "complete"
        } else {
            "known subtotal; incomplete"
        }
    ))
}

fn kind_label(kind: &str) -> &str {
    match kind {
        HARNESS_ESTIMATE => "harness-calculated estimate",
        other => other,
    }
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

fn render_counters(counters: &Counters) -> Vec<String> {
    render_named(&[
        ("input", &counters.input),
        ("output", &counters.output),
        ("reasoning", &counters.reasoning),
        ("cache_read", &counters.cache_read),
        ("cache_write", &counters.cache_write),
    ])
}

fn render_named(counters: &[(&str, &Counter)]) -> Vec<String> {
    counters
        .iter()
        .map(
            |&(name, counter)| match (counter.amount, counter.known_subtotal, counter.at_least) {
                (Some(value), _, _) => format!("{name} {value} (complete)"),
                (_, Some(value), _) => format!(
                    "{name} {value} (known subtotal; incomplete; {} missing)",
                    counter.missing
                ),
                (_, _, Some(min)) => format!(
                    "{name} at least {min}; {} (incomplete; {} missing)",
                    counter.at_most.map_or_else(
                        || "upper bound unestablished".to_owned(),
                        |max| format!("at most {max}")
                    ),
                    counter.missing
                ),
                _ => format!("{name} unmeasured ({} missing)", counter.missing),
            },
        )
        .collect()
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
    pub possibly_incomplete: bool,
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
    /// The same union with tokens added across harnesses, one total per
    /// accounting basis.
    pub token_totals: Vec<TokenTotal>,
    pub sessions: Vec<SessionUsage>,
    pub unmeasured: Vec<Unmeasured>,
}

impl FleetUsage {
    /// An unreadable retained record may match any selection or session family.
    /// Keep its handle visible and qualify every total without discarding known amounts.
    pub fn include_unmeasured_records(&mut self, records: Vec<Unmeasured>) {
        if records.is_empty() {
            return;
        }
        self.selection.possibly_incomplete = true;
        let count = records.len();
        self.unmeasured.extend(records);
        for total in self.token_totals.iter_mut().chain(
            self.groups
                .iter_mut()
                .flat_map(|group| group.token_totals.iter_mut()),
        ) {
            total.qualify_unmeasured(count);
        }
        for total in self.totals.iter_mut().chain(
            self.groups
                .iter_mut()
                .flat_map(|group| group.totals.iter_mut()),
        ) {
            total.complete = false;
            total.coverage.unmeasured_runs += count;
            total.notes.push("selection-possibly-incomplete".to_owned());
            for counter in [
                &mut total.counters.input,
                &mut total.counters.output,
                &mut total.counters.reasoning,
                &mut total.counters.cache_read,
                &mut total.counters.cache_write,
            ] {
                counter.complete = false;
                counter.amount = None;
                counter.at_most = None;
            }
            for counter in total.disjoint.each_mut() {
                counter.complete = false;
                counter.amount = None;
                counter.at_most = None;
            }
            for money in &mut total.money {
                money.complete = false;
                money.amount = None;
                money.at_most = None;
            }
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct FleetGroup {
    pub by: GroupBy,
    pub key: Option<String>,
    pub runs: Vec<String>,
    pub totals: Vec<HarnessTotal>,
    pub token_totals: Vec<TokenTotal>,
}

/// One harness and accounting basis, with independent category coverage.
/// `tokens` contains comparable known subtotals; overlapping session unions
/// withhold those subtotals and carry bounds in `counters` instead.
#[derive(Clone, Debug, Serialize)]
pub struct HarnessTotal {
    pub harness: String,
    pub basis: Option<AccountingBasis>,
    pub sessions: usize,
    /// The figures summed: each unshared session whole, and each selected
    /// run's own span of a split session.
    pub figures: usize,
    /// The run spans among `figures`.
    pub spans: usize,
    pub runs: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Tokens>,
    pub counted: Counted,
    pub counters: Counters,
    /// The same counters in disjoint categories under the harness's own
    /// convention, which is what adds across harnesses.
    pub disjoint: DisjointCounters,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub convention: Option<TokenConvention>,
    /// Sessions whose counters the convention does not determine, by category.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub disjoint_missing: BTreeMap<&'static str, usize>,
    pub coverage: CoverageCounts,
    /// How the partition's sessions are known to share no events, and which
    /// of them the recordings relate, as tapes states it for a summary.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overlap: Option<UsageOverlap>,
    pub complete: bool,
    /// Figures, not sessions, without a usable amount: each span of a shared
    /// session counts once.
    pub money_missing_sessions: usize,
    /// The figures among `money_missing_sessions` with a zero beside
    /// positive usage.
    pub money_unpriced_sessions: usize,
    /// One total per money kind; kinds are never added together.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub money: Vec<MoneyTotal>,
    /// The figures' list-price estimates added, beside the harness money.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub list_price_estimate: Option<EstimateTotal>,
    /// tapes' cost coverage over the sessions that report one: complete only
    /// when each is, with their zero-written counts summed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_coverage: Option<CostCoverage>,
    pub models: Vec<ModelKey>,
    pub notes: Vec<String>,
}

/// Token totals of one accounting basis added across harnesses through the
/// disjoint categories, each harness converted from its own convention.
/// Bases are never combined: a figure of another basis is another total.
/// Each category has its own coverage, sessions that may share events leave
/// bounds instead of a sum, and a category some session did not record is a
/// known subtotal.
#[derive(Clone, Debug, Serialize)]
pub struct TokenTotal {
    pub basis: Option<AccountingBasis>,
    pub harnesses: Vec<String>,
    pub conventions: BTreeMap<String, TokenConvention>,
    pub sessions: usize,
    pub runs: usize,
    /// Selected runs of these harnesses no measurement reached, and records
    /// whose harness cannot be established.
    pub unmeasured_runs: usize,
    pub categories: DisjointCounters,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub missing: BTreeMap<&'static str, usize>,
    pub complete: bool,
    pub notes: Vec<String>,
}

impl TokenTotal {
    /// An unreadable record may belong to any selection, whatever its harness:
    /// keep the known figures and withhold every complete amount and upper
    /// bound.
    fn qualify_unmeasured(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        self.unmeasured_runs += count;
        self.complete = false;
        self.notes.push("selection-possibly-incomplete".to_owned());
        for counter in self.categories.each_mut() {
            counter.complete = false;
            counter.amount = None;
            counter.at_most = None;
        }
    }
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
/// `forked` counts sessions a fork run executed in, and `overlapping` the
/// sessions in overlap groups, whose union is bounded rather than summed.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct CoverageCounts {
    pub session: usize,
    pub read_window: usize,
    pub since_reset: usize,
    pub no_accounting: usize,
    pub partial: usize,
    pub forked: usize,
    pub unmeasured_runs: usize,
    pub source_incomplete: usize,
    pub overlapping: usize,
    pub event_counter_coverage_unavailable: usize,
}

/// Comparable harness estimates, with a complete amount, known subtotal or
/// overlap bounds. A missing upper bound means consumption beyond the measured
/// observations is unestablished.
#[derive(Clone, Debug, Serialize)]
pub struct MoneyTotal {
    pub kind: String,
    pub currency: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub known_subtotal: Option<f64>,
    pub at_least: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_most: Option<f64>,
    pub pricing_basis: &'static str,
    pub sessions: usize,
    pub complete: bool,
    pub missing: usize,
}

/// The list-price estimates of a partition's figures added: an amount, a
/// known subtotal or overlap bounds, as money totals follow. A figure priced
/// with bounds, for cache writes of unrecorded TTL, leaves only bounds, and
/// its upper bound counts toward the total's.
#[derive(Clone, Debug, Serialize)]
pub struct EstimateTotal {
    pub kind: &'static str,
    pub currency: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub known_subtotal: Option<f64>,
    pub at_least: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_most: Option<f64>,
    pub figures: usize,
    pub missing: usize,
    pub complete: bool,
    pub models: Vec<PricedModel>,
}

/// One category's measured subtotal or overlap bounds. Missing values and
/// events tapes did not count withhold the complete amount and upper bound.
#[derive(Clone, Debug, Serialize)]
pub struct Counter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub known_subtotal: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_least: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_most: Option<u64>,
    pub counted: usize,
    pub missing: usize,
    pub complete: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct Counters {
    pub input: Counter,
    pub output: Counter,
    pub reasoning: Counter,
    pub cache_read: Counter,
    pub cache_write: Counter,
}

/// One category's figures per session or total, in the categories tapes
/// defines: uncached input, cache read, cache write across TTLs and output;
/// reasoning is a share of output and `total` the four categories' sum.
#[derive(Clone, Debug, Serialize)]
pub struct DisjointCounters {
    pub uncached_input: Counter,
    pub cache_read: Counter,
    pub cache_write: Counter,
    pub output: Counter,
    pub reasoning: Counter,
    pub total: Counter,
}

impl DisjointCounters {
    fn each(&self) -> [&Counter; 6] {
        [
            &self.uncached_input,
            &self.cache_read,
            &self.cache_write,
            &self.output,
            &self.reasoning,
            &self.total,
        ]
    }

    fn each_mut(&mut self) -> [&mut Counter; 6] {
        [
            &mut self.uncached_input,
            &mut self.cache_read,
            &mut self.cache_write,
            &mut self.output,
            &mut self.reasoning,
            &mut self.total,
        ]
    }

    fn complete(&self) -> bool {
        self.each().iter().all(|counter| counter.complete)
    }

    /// Partitions' counters added, each category on its own. A partition that
    /// never recorded a category adds nothing to a known figure but leaves
    /// the total without an upper bound; a partition whose union overlaps has
    /// no comparable subtotal to add.
    fn combine(parts: &[&Self]) -> Self {
        let sum = |pick: fn(&Self) -> &Counter| {
            let counters: Vec<_> = parts.iter().map(|part| pick(part)).collect();
            combine_counters(&counters)
        };
        Self {
            uncached_input: sum(|part| &part.uncached_input),
            cache_read: sum(|part| &part.cache_read),
            cache_write: sum(|part| &part.cache_write),
            output: sum(|part| &part.output),
            reasoning: sum(|part| &part.reasoning),
            total: sum(|part| &part.total),
        }
    }
}

/// Counters over disjoint sets of sessions, added.
fn combine_counters(parts: &[&Counter]) -> Counter {
    let add = |values: Vec<Option<u64>>| {
        values
            .into_iter()
            .try_fold(0u64, |sum, value| sum.checked_add(value?))
    };
    let recorded: Vec<_> = parts.iter().filter(|part| part.counted > 0).collect();
    let known = recorded
        .iter()
        .map(|part| part.known_subtotal)
        .collect::<Vec<_>>();
    let known_subtotal = if recorded.is_empty() {
        None
    } else {
        add(known)
    };
    let amount = if parts.is_empty() || !parts.iter().all(|part| part.complete) {
        None
    } else {
        add(parts.iter().map(|part| part.amount).collect())
    };
    // A figure whose amount cannot be stated is never complete.
    let complete = amount.is_some();
    let at_most = if parts.is_empty() {
        None
    } else {
        add(parts.iter().map(|part| part.at_most).collect())
    };
    Counter {
        amount,
        known_subtotal,
        at_least: recorded
            .iter()
            .filter_map(|part| part.at_least)
            .reduce(u64::saturating_add),
        at_most,
        counted: parts.iter().map(|part| part.counted).sum(),
        missing: parts.iter().map(|part| part.missing).sum(),
        complete,
    }
}

/// A session's counters in disjoint categories under its harness's
/// convention. A category is complete only when every native counter it is
/// derived from is.
#[derive(Clone, Debug, Serialize)]
pub struct SessionDisjoint {
    pub convention: TokenConvention,
    pub categories: DisjointCounters,
    /// Categories the native counters do not determine under the convention.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<&'static str>,
}

impl SessionDisjoint {
    /// Each category is complete as tapes states it for the figure, unless
    /// the read itself is `source_complete` no longer. A total is present
    /// only when tapes found the four summed categories complete.
    fn new(disjoint: &DisjointTokens, source_complete: bool) -> Self {
        let completeness = &disjoint.measurement_completeness;
        let counter = |value: Option<u64>, complete: bool| {
            let complete = value.is_some() && source_complete && complete;
            Counter {
                amount: value.filter(|_| complete),
                known_subtotal: value,
                at_least: value,
                at_most: value.filter(|_| complete),
                counted: usize::from(value.is_some()),
                missing: usize::from(value.is_none()),
                complete,
            }
        };
        let category =
            |value: Option<u64>, name: &str| counter(value, completeness.is_complete(&[name]));
        Self {
            convention: disjoint.convention,
            categories: DisjointCounters {
                uncached_input: category(disjoint.uncached_input, "uncached_input"),
                cache_read: category(disjoint.cache_read, "cache_read"),
                cache_write: category(
                    disjoint.cache_write.map(|writes| writes.total()),
                    "cache_write",
                ),
                output: category(disjoint.output, "output"),
                reasoning: category(disjoint.reasoning, "reasoning"),
                total: counter(disjoint.total, completeness.is_complete(&SUMMED_CATEGORIES)),
            },
            missing: disjoint.missing.clone(),
        }
    }
}

type TokenGetter = fn(Option<&Tokens>) -> Option<u64>;

/// Whether tapes records a reason against the read as a whole, one no single
/// counter's events carry: events that did not record a counter or a price
/// qualify only that counter.
fn qualifies_the_read(completeness: &MeasurementCompleteness) -> bool {
    completeness
        .iter()
        .flat_map(|(_, reasons)| reasons)
        .any(|reason| {
            !matches!(
                reason,
                MeasurementReason::MissingCounter
                    | MeasurementReason::MissingPrice
                    | MeasurementReason::Unpriced
            )
        })
}

/// Each qualified counter with the labels of tapes' reasons.
fn incomplete_reasons(
    completeness: &MeasurementCompleteness,
) -> BTreeMap<String, Vec<&'static str>> {
    completeness
        .iter()
        .map(|(counter, reasons)| {
            (
                counter.to_owned(),
                reasons.iter().map(|reason| reason.label()).collect(),
            )
        })
        .collect()
}

impl Counters {
    /// The counters of one figure as tapes states them. A counter is complete
    /// when the figure holds an amount, tapes counted its events and records
    /// no reason against it, and the read is `source_complete`; one some
    /// counted events did not record is a known subtotal.
    fn new(
        tokens: Option<&Tokens>,
        coverage: &BTreeMap<String, MeasurementCoverage>,
        completeness: &MeasurementCompleteness,
        source_complete: bool,
    ) -> Self {
        let counter = |name: &str, get: TokenGetter| {
            let value = get(tokens);
            let events = coverage.get(name).copied();
            let complete = value.is_some()
                && source_complete
                && !coverage.is_empty()
                && completeness.is_complete(&[name]);
            Counter {
                amount: value.filter(|_| complete),
                known_subtotal: value,
                at_least: value,
                at_most: value.filter(|_| complete),
                counted: events.map_or(usize::from(value.is_some()), |events| events.measured),
                missing: events.map_or(usize::from(value.is_none()), |events| events.missing),
                complete,
            }
        };
        Self {
            input: counter("input", |t| t.and_then(|t| t.input)),
            output: counter("output", |t| t.and_then(|t| t.output)),
            reasoning: counter("reasoning", |t| t.and_then(|t| t.reasoning)),
            cache_read: counter("cache_read", |t| t.and_then(|t| t.cache_read)),
            cache_write: counter("cache_write", |t| t.and_then(|t| t.cache_write)),
        }
    }
}

fn nonzero_tokens(tokens: &Tokens) -> bool {
    [
        tokens.input,
        tokens.output,
        tokens.reasoning,
        tokens.cache_read,
        tokens.cache_write,
    ]
    .into_iter()
    .flatten()
    .any(|value| value > 0)
}

/// tapes withholds a written zero beside usage as a price and counts it in
/// `cost_coverage`, so an absent cost with a zero-written observation is
/// unpriced rather than unmeasured.
fn classify_money(
    cost: Option<&Cost>,
    coverage: Option<&CostCoverage>,
    tokens: Option<&Tokens>,
    witnessed_request: bool,
    positive_related_usage: bool,
) -> MoneyStatus {
    let Some(cost) = cost.filter(|cost| cost.usd.is_finite() && cost.usd >= 0.0) else {
        return if coverage.is_some_and(|coverage| coverage.zero_written_observations > 0) {
            MoneyStatus::Unpriced
        } else {
            MoneyStatus::Unmeasured
        };
    };
    if cost.usd > 0.0 {
        return MoneyStatus::Measured;
    }
    if positive_related_usage || tokens.is_some_and(nonzero_tokens) {
        return MoneyStatus::Unpriced;
    }
    let recorded_zero = tokens.is_some_and(recorded_zero_tokens);
    if witnessed_request && recorded_zero {
        MoneyStatus::Measured
    } else {
        MoneyStatus::Unmeasured
    }
}

/// Whether tapes' cost coverage leaves every priced observation priced.
fn priced_completely(coverage: Option<&CostCoverage>) -> bool {
    coverage.is_none_or(|coverage| coverage.complete)
}

/// The kind tapes names on a cost it read.
fn cost_kind(cost: &Cost) -> String {
    serde_json::to_value(cost)
        .ok()
        .and_then(|wire| wire["kind"].as_str().map(str::to_owned))
        .unwrap_or_else(|| HARNESS_ESTIMATE.to_owned())
}

fn recorded_zero_tokens(tokens: &Tokens) -> bool {
    [
        tokens.input,
        tokens.output,
        tokens.reasoning,
        tokens.cache_read,
        tokens.cache_write,
    ]
    .into_iter()
    .all(|value| value == Some(0))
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
    /// The backend session's measurement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub measurement: Option<Measurement>,
    /// A shared session divided among its selected runs' spans; the
    /// remainder holds what the unselected runs and no run consumed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub split: Option<SessionSplit>,
    /// Why a shared session counts whole instead of by its runs' spans.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub split_reason: Option<&'static str>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Unmeasured {
    pub handle: String,
    pub harness: Option<String>,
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
    let mut members: BTreeMap<(String, String), Vec<&RetainedRun>> = BTreeMap::new();
    for run in selected {
        if run.read_error.is_none() {
            if let Some(key) = run.scope_key() {
                members.entry(key).or_default().push(run);
            }
        }
    }
    let mut sessions: BTreeMap<(String, String), SessionUsage> = BTreeMap::new();
    let mut recordings: BTreeMap<(String, String), Session> = BTreeMap::new();
    let mut unmeasured = Vec::new();
    for run in selected {
        if let Some(reason) = run.read_error {
            unmeasured.push(Unmeasured {
                handle: run.handle.clone(),
                harness: Some(run.meta.backend.clone()),
                reason: reason.to_owned(),
            });
            continue;
        }
        let Some(key) = run.scope_key() else {
            let reason = if crate::hosted::is_hosted(&run.meta) {
                "hosted run: its usage is the provider session's, with no local recording"
            } else {
                "no backend session was recorded for this run"
            };
            unmeasured.push(Unmeasured {
                handle: run.handle.clone(),
                harness: Some(run.meta.backend.clone()),
                reason: reason.to_owned(),
            });
            continue;
        };
        if let Some(session) = sessions.get_mut(&key) {
            session.runs.push(run.handle.clone());
            continue;
        }
        let peers = scope_runs(retained, run);
        let (usage, recording) = measure(stores, run, &peers, Division::Selected(&members[&key]));
        if let Some(recording) = recording.filter(|_| usage.measurement.is_some()) {
            recordings.insert(key.clone(), recording);
        }
        if let Some(reason) = usage.reason.clone().filter(|_| usage.measurement.is_none()) {
            unmeasured.push(Unmeasured {
                handle: run.handle.clone(),
                harness: Some(run.meta.backend.clone()),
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
                    split: usage.split,
                    split_reason: usage.run_span_reason,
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
                    harness: Some(session.harness.clone()),
                    reason: session.usage.reason.clone().unwrap_or_default(),
                });
            }
        }
    }

    let produces = |harness: &str| stores.accounting_bases(harness);
    let relations = Relations::of(&sessions, recordings);
    let totals = harness_totals(selected, &sessions, &relations, &unmeasured);
    let token_totals = across_harnesses(&totals, &produces);
    let groups = by
        .map(|by| {
            let mut keys: BTreeMap<Option<String>, Vec<&RetainedRun>> = BTreeMap::new();
            for run in selected {
                keys.entry(by.of(run)).or_default().push(run);
            }
            keys.into_iter()
                .map(|(key, runs)| {
                    let totals = harness_totals(&runs, &sessions, &relations, &unmeasured);
                    FleetGroup {
                        by,
                        key,
                        runs: runs.iter().map(|run| run.handle.clone()).collect(),
                        token_totals: across_harnesses(&totals, &produces),
                        totals,
                    }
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
        token_totals,
        sessions: sessions.into_values().collect(),
        unmeasured,
    }
}

/// The overlap groups tapes forms among the fleet's sessions from what their
/// recordings and stores declare and hold: a fork origin or parent, a shared
/// fork source, or a shared request id or message uuid. Sessions of one
/// harness are related together; no evidence relates sessions of different
/// harnesses. Sessions are named by their position among the fleet's.
#[derive(Default)]
struct Relations {
    /// Each fleet session's id, by position.
    ids: Vec<String>,
    /// The sessions whose id check kept only a sample of their ids.
    sampled: BTreeSet<usize>,
    groups: Vec<OverlapGroup>,
}

/// One overlap group: its members and what tapes says relates them.
struct OverlapGroup {
    members: BTreeSet<usize>,
    related: RelatedSessions,
}

impl Relations {
    fn of(
        sessions: &BTreeMap<(String, String), SessionUsage>,
        mut recordings: BTreeMap<(String, String), Session>,
    ) -> Self {
        let mut relations = Self::default();
        let mut harnesses: BTreeMap<&str, (Vec<Session>, Vec<usize>)> = BTreeMap::new();
        for (position, key) in sessions.keys().enumerate() {
            relations.ids.push(key.1.clone());
            let Some(recording) = recordings.remove(key) else {
                continue;
            };
            let evidence = recording
                .usage_detail
                .as_ref()
                .and_then(|detail| detail.copy_evidence.as_ref());
            if evidence.is_some_and(CopyEvidence::sampled) {
                relations.sampled.insert(position);
            }
            let (held, positions) = harnesses.entry(key.0.as_str()).or_default();
            held.push(recording);
            positions.push(position);
        }
        for (held, positions) in harnesses.into_values() {
            // No session's event keys are read, so every group's union is
            // withheld and bounded.
            let (aggregate, _) = agent_tapes_core::usage::partitioned_aggregate(&held, &[]);
            for related in aggregate
                .totals
                .overlap
                .into_iter()
                .flat_map(|overlap| overlap.related)
            {
                let members = held
                    .iter()
                    .zip(&positions)
                    .filter(|(session, _)| related.sessions.contains(&session.id))
                    .map(|(_, position)| *position)
                    .collect();
                relations.groups.push(OverlapGroup { members, related });
            }
        }
        relations
    }

    /// The overlap groups among `members`, each with the members it holds: a
    /// group of which `members` holds fewer than two adds as unrelated.
    fn held(&self, members: &BTreeSet<usize>) -> Vec<(&OverlapGroup, Vec<usize>)> {
        self.groups
            .iter()
            .map(|group| {
                let held: Vec<usize> = group.members.intersection(members).copied().collect();
                (group, held)
            })
            .filter(|(_, held)| held.len() > 1)
            .collect()
    }

    /// How `members` are known to share no events, and which of them the
    /// recordings relate, as tapes states it for a summary.
    fn overlap(
        &self,
        members: &BTreeSet<usize>,
        held: &[(&OverlapGroup, Vec<usize>)],
    ) -> Option<UsageOverlap> {
        if members.len() < 2 {
            return None;
        }
        let grouped: usize = held.iter().map(|(_, held)| held.len()).sum();
        let disjoint = members.len() - grouped + held.len() > 1;
        let sampled: Vec<String> = members
            .iter()
            .filter(|member| disjoint && self.sampled.contains(member))
            .map(|member| self.ids[*member].clone())
            .collect();
        Some(UsageOverlap {
            disjointness: disjoint.then_some(if sampled.is_empty() {
                Disjointness::InferredFromAbsentCopyEvidence
            } else {
                Disjointness::InferredFromSampledCopyEvidence
            }),
            sampled,
            related: held
                .iter()
                .map(|(group, held)| RelatedSessions {
                    sessions: held
                        .iter()
                        .map(|member| self.ids[*member].clone())
                        .collect(),
                    evidence: group.related.evidence.clone(),
                    union: RelatedUnion::Withheld,
                    withheld: if held.len() < group.members.len() {
                        vec![UnionWithheld::PartialSelection]
                    } else {
                        group.related.withheld.clone()
                    },
                })
                .collect(),
        })
    }
}

/// The least a union of sessions holds: each unrelated session whole and the
/// largest member of each overlap group in `units`.
fn least<T: Copy + PartialOrd + Default>(
    values: &BTreeMap<usize, T>,
    units: &[Vec<usize>],
    add: fn(T, T) -> T,
) -> T {
    let grouped: BTreeSet<usize> = units.iter().flatten().copied().collect();
    let unrelated = values
        .iter()
        .filter(|(member, _)| !grouped.contains(member))
        .fold(T::default(), |sum, (_, value)| add(sum, *value));
    units
        .iter()
        .map(|unit| {
            unit.iter()
                .filter_map(|member| values.get(member).copied())
                .fold(
                    T::default(),
                    |max, value| if value > max { value } else { max },
                )
        })
        .fold(unrelated, add)
}

#[derive(Default)]
struct Sum {
    total: u64,
    /// Each session's figures added, by its position among the fleet's.
    sessions: BTreeMap<usize, u64>,
    counted: usize,
    complete: usize,
    overflow: bool,
}

impl Sum {
    fn add(&mut self, session: usize, counter: &Counter) {
        if let Some(value) = counter.known_subtotal {
            self.overflow |= self.total.checked_add(value).is_none();
            self.total = self.total.saturating_add(value);
            let held = self.sessions.entry(session).or_default();
            *held = held.saturating_add(value);
            self.counted += 1;
            self.complete += usize::from(counter.complete);
        }
    }

    /// The figures added, as a sum where `units` holds no overlap group, and
    /// otherwise bounded from the least the union holds to the sum.
    fn counter(&self, scopes: usize, scope_complete: bool, units: &[Vec<usize>]) -> Counter {
        let overlap = !units.is_empty();
        let complete = scope_complete
            && !overlap
            && !self.overflow
            && self.counted > 0
            && self.complete == scopes;
        Counter {
            amount: complete.then_some(self.total),
            known_subtotal: (self.counted > 0 && !overlap && !self.overflow).then_some(self.total),
            at_least: (self.counted > 0).then(|| {
                if overlap {
                    least(&self.sessions, units, u64::saturating_add)
                } else {
                    self.total
                }
            }),
            at_most: (scope_complete
                && !self.overflow
                && self.complete == scopes
                && self.counted > 0)
                .then_some(self.total),
            counted: self.counted,
            missing: scopes - self.counted,
            complete,
        }
    }
}

#[derive(Default)]
struct HarnessSum {
    basis: Option<AccountingBasis>,
    sessions: usize,
    /// The positions of the sessions whose figures were added.
    members: BTreeSet<usize>,
    figures: usize,
    spans: usize,
    runs: usize,
    estimate: EstimateSum,
    input: Sum,
    output: Sum,
    reasoning: Sum,
    cache_read: Sum,
    cache_write: Sum,
    disjoint: DisjointSums,
    convention: Option<TokenConvention>,
    disjoint_missing: BTreeMap<&'static str, usize>,
    coverage: CoverageCounts,
    money: BTreeMap<(String, &'static str), MoneySum>,
    money_sessions: usize,
    money_unpriced_sessions: usize,
    cost_coverage: Option<CostCoverage>,
    models: BTreeSet<ModelKey>,
    notes: BTreeSet<String>,
}

/// A partition's sessions summed in each disjoint category.
#[derive(Default)]
struct DisjointSums {
    uncached_input: Sum,
    cache_read: Sum,
    cache_write: Sum,
    output: Sum,
    reasoning: Sum,
    total: Sum,
}

impl DisjointSums {
    fn add(&mut self, position: usize, session: &DisjointCounters) {
        self.uncached_input.add(position, &session.uncached_input);
        self.cache_read.add(position, &session.cache_read);
        self.cache_write.add(position, &session.cache_write);
        self.output.add(position, &session.output);
        self.reasoning.add(position, &session.reasoning);
        self.total.add(position, &session.total);
    }

    fn counters(
        &self,
        sessions: usize,
        scope_complete: bool,
        units: &[Vec<usize>],
    ) -> DisjointCounters {
        let counter = |sum: &Sum| sum.counter(sessions, scope_complete, units);
        DisjointCounters {
            uncached_input: counter(&self.uncached_input),
            cache_read: counter(&self.cache_read),
            cache_write: counter(&self.cache_write),
            output: counter(&self.output),
            reasoning: counter(&self.reasoning),
            total: counter(&self.total),
        }
    }
}

/// One money kind and currency summed over a partition's sessions.
#[derive(Default)]
struct MoneySum {
    total: f64,
    max: f64,
    by_session: BTreeMap<usize, f64>,
    sessions: usize,
    complete: usize,
}

impl MoneySum {
    fn add(&mut self, session: usize, money: &Money) {
        self.total += money.amount;
        self.max = self.max.max(money.amount);
        *self.by_session.entry(session).or_default() += money.amount;
        self.sessions += 1;
        self.complete += usize::from(money.complete);
    }

    fn total(
        &self,
        (kind, currency): (String, &'static str),
        sessions: usize,
        scope_complete: bool,
        units: &[Vec<usize>],
    ) -> MoneyTotal {
        let overlap = !units.is_empty();
        let finite = self.total.is_finite();
        let every_session = self.sessions == sessions && self.complete == sessions;
        let complete = scope_complete && !overlap && finite && every_session;
        MoneyTotal {
            kind,
            currency,
            amount: complete.then_some(self.total),
            known_subtotal: (!overlap && finite).then_some(self.total),
            at_least: if !finite {
                self.max
            } else if overlap {
                least(&self.by_session, units, |sum, value| sum + value)
            } else {
                self.total
            },
            at_most: (scope_complete && finite && every_session).then_some(self.total),
            pricing_basis: "unknown",
            sessions: self.sessions,
            complete,
            missing: sessions - self.sessions,
        }
    }
}

/// Reasons that leave a figure's list price between its bounds: a price that
/// lies between rates, never a price or a counter that is missing.
const BOUNDED_PRICE_REASONS: [MeasurementReason; 3] = [
    MeasurementReason::TtlUnrecorded,
    MeasurementReason::RequestTermsUnknown,
    MeasurementReason::BillingUnestablished,
];

/// List-price estimates summed over a partition's figures.
#[derive(Default)]
struct EstimateSum {
    currency: Option<String>,
    low: f64,
    high: f64,
    max: f64,
    by_session: BTreeMap<usize, f64>,
    figures: usize,
    complete: usize,
    /// Figures whose upper bound holds their price: complete, or between
    /// rates alone.
    bounded: usize,
    models: BTreeSet<PricedModel>,
}

impl EstimateSum {
    fn add(&mut self, session: usize, estimate: Option<&ListPriceEstimate>) {
        let Some(estimate) = estimate else {
            return;
        };
        let (Some(low), Some(high)) = (
            estimate.amount.or(estimate.at_least),
            estimate.amount.or(estimate.at_most),
        ) else {
            return;
        };
        self.currency
            .get_or_insert_with(|| estimate.currency.clone());
        self.low += low;
        self.high += high;
        self.max = self.max.max(low);
        *self.by_session.entry(session).or_default() += low;
        self.figures += 1;
        self.complete += usize::from(estimate.is_complete());
        self.bounded += usize::from(
            estimate
                .measurement_completeness
                .iter()
                .flat_map(|(_, reasons)| reasons)
                .all(|reason| BOUNDED_PRICE_REASONS.contains(reason)),
        );
        self.models.extend(estimate.models.iter().cloned());
    }

    fn total(
        &self,
        figures: usize,
        scope_complete: bool,
        units: &[Vec<usize>],
    ) -> Option<EstimateTotal> {
        let overlap = !units.is_empty();
        let currency = self.currency.clone()?;
        let finite = self.low.is_finite() && self.high.is_finite();
        let every = self.figures == figures && self.complete == figures;
        let bounded = self.figures == figures && self.bounded == figures;
        let exact = (self.high - self.low).abs() <= f64::EPSILON * self.high.abs().max(1.0);
        let complete = scope_complete && !overlap && finite && every && exact;
        Some(EstimateTotal {
            kind: agent_tapes_core::pricing::ESTIMATE_KIND,
            currency,
            amount: complete.then_some(self.low),
            known_subtotal: (!overlap && finite && exact).then_some(self.low),
            at_least: if !finite {
                self.max
            } else if overlap {
                least(&self.by_session, units, |sum, value| sum + value)
            } else {
                self.low
            },
            at_most: (scope_complete && finite && bounded).then_some(self.high),
            figures: self.figures,
            missing: figures - self.figures,
            complete,
            models: self.models.iter().cloned().collect(),
        })
    }
}

fn basis_label(basis: Option<AccountingBasis>) -> &'static str {
    match basis {
        Some(AccountingBasis::RecordedTotal) => "recorded-total",
        Some(AccountingBasis::SummedRequests) => "summed-requests",
        None => "unestablished-basis",
    }
}

/// Comparable totals partitioned by harness and accounting basis. Sessions
/// no evidence relates add as disjoint; the sessions of an overlap group
/// within a partition leave its figures bounded, from the largest member of
/// each group to the sum.
fn harness_totals(
    runs: &[&RetainedRun],
    sessions: &BTreeMap<(String, String), SessionUsage>,
    relations: &Relations,
    unmeasured: &[Unmeasured],
) -> Vec<HarnessTotal> {
    let positions: BTreeMap<&(String, String), usize> = sessions
        .keys()
        .enumerate()
        .map(|(position, key)| (key, position))
        .collect();
    let mut sums: BTreeMap<(String, &'static str), HarnessSum> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut incomplete = BTreeSet::new();
    let mut unproven = BTreeSet::new();
    for run in runs {
        let key = run.scope_key();
        let session = key.as_ref().and_then(|key| sessions.get(key));
        // A split session counts each selected run's own span; any other
        // counts its whole measurement once.
        let span = session
            .and_then(|session| session.usage.split.as_ref())
            .and_then(|split| split.spans.iter().find(|span| span.handle == run.handle));
        let measurement = match span {
            Some(span) => Some(&span.measurement),
            None => session.and_then(|session| session.usage.measurement.as_ref()),
        };
        let basis = measurement
            .and_then(|m| m.accounting.as_ref())
            .map(|a| a.basis);
        let sum = sums
            .entry((run.meta.backend.clone(), basis_label(basis)))
            .or_default();
        sum.basis = basis;
        sum.runs += 1;
        let (Some(key), Some(session), Some(measurement)) = (key, session, measurement) else {
            continue;
        };
        let first = seen.insert(key.clone());
        if !first && span.is_none() {
            continue;
        }
        let position = positions[&key];
        sum.members.insert(position);
        sum.figures += 1;
        if span.is_some() {
            sum.spans += 1;
        }
        if first {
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
        }
        if !measurement.source_complete && incomplete.insert(key.clone()) {
            sum.coverage.source_incomplete += 1;
        }
        if measurement
            .notes
            .iter()
            .any(|note| note == "event-counter-coverage-unavailable")
            && unproven.insert(key.clone())
        {
            sum.coverage.event_counter_coverage_unavailable += 1;
        }
        sum.notes.extend(measurement.notes.iter().cloned());
        if let Some(reason) = session.usage.split_reason {
            sum.notes.insert(reason.to_owned());
        }
        sum.estimate
            .add(position, measurement.list_price_estimate.as_ref());
        sum.input.add(position, &measurement.counters.input);
        sum.output.add(position, &measurement.counters.output);
        sum.reasoning.add(position, &measurement.counters.reasoning);
        sum.cache_read
            .add(position, &measurement.counters.cache_read);
        sum.cache_write
            .add(position, &measurement.counters.cache_write);
        match &measurement.disjoint {
            Some(disjoint) => {
                sum.disjoint.add(position, &disjoint.categories);
                sum.convention = Some(disjoint.convention);
                for name in &disjoint.missing {
                    *sum.disjoint_missing.entry(name).or_default() += 1;
                }
            }
            None if measurement.tokens.is_some() => {
                *sum.disjoint_missing.entry("convention").or_default() += 1;
            }
            None => {}
        }
        sum.money_unpriced_sessions +=
            usize::from(measurement.money_status == MoneyStatus::Unpriced);
        sum.money_sessions += usize::from(!measurement.money.is_empty());
        for money in &measurement.money {
            sum.money
                .entry((money.kind.clone(), money.currency))
                .or_default()
                .add(position, money);
        }
        if let Some(coverage) = &measurement.cost_coverage {
            let total = sum.cost_coverage.get_or_insert(CostCoverage {
                complete: true,
                ..CostCoverage::default()
            });
            total.complete &= coverage.complete;
            total.zero_written_requests += coverage.zero_written_requests;
            total.zero_written_observations += coverage.zero_written_observations;
        }
        for model in &measurement.models {
            sum.models.insert(ModelKey {
                model: model.model.clone(),
                variant: model.variant.clone(),
            });
        }
    }
    sums.into_iter()
        .map(|((harness, _), mut sum)| {
            sum.coverage.unmeasured_runs = runs
                .iter()
                .filter(|run| {
                    run.meta.backend == harness
                        && unmeasured.iter().any(|entry| entry.handle == run.handle)
                })
                .count();
            let figures = sum.figures;
            let held = relations.held(&sum.members);
            let overlap = relations.overlap(&sum.members, &held);
            let units: Vec<Vec<usize>> = held.into_iter().map(|(_, held)| held).collect();
            if !units.is_empty() {
                sum.coverage.overlapping = units.iter().map(Vec::len).sum();
                sum.notes.insert("session-overlap-unresolved".to_owned());
            }
            let coverage = sum.coverage;
            let scope_complete = sum.sessions > 0
                && coverage.read_window == 0
                && coverage.since_reset == 0
                && coverage.no_accounting == 0
                && coverage.partial == 0
                && coverage.source_incomplete == 0
                && coverage.unmeasured_runs == 0;
            let counters = Counters {
                input: sum.input.counter(figures, scope_complete, &units),
                output: sum.output.counter(figures, scope_complete, &units),
                reasoning: sum.reasoning.counter(figures, scope_complete, &units),
                cache_read: sum.cache_read.counter(figures, scope_complete, &units),
                cache_write: sum.cache_write.counter(figures, scope_complete, &units),
            };
            let disjoint = sum.disjoint.counters(figures, scope_complete, &units);
            let tokens = Tokens {
                input: counters.input.known_subtotal,
                output: counters.output.known_subtotal,
                reasoning: counters.reasoning.known_subtotal,
                cache_read: counters.cache_read.known_subtotal,
                cache_write: counters.cache_write.known_subtotal,
            };
            let any_tokens = [
                tokens.input,
                tokens.output,
                tokens.reasoning,
                tokens.cache_read,
                tokens.cache_write,
            ]
            .into_iter()
            .any(|value| value.is_some());
            let money: Vec<_> = std::mem::take(&mut sum.money)
                .into_iter()
                .map(|(key, money)| money.total(key, figures, scope_complete, &units))
                .collect();
            let money_complete = !money.is_empty() && money.iter().all(|money| money.complete);
            let complete = counters.input.complete
                && counters.output.complete
                && counters.reasoning.complete
                && counters.cache_read.complete
                && counters.cache_write.complete
                && money_complete;
            HarnessTotal {
                counted: Counted {
                    input: sum.input.counted,
                    output: sum.output.counted,
                    reasoning: sum.reasoning.counted,
                    cache_read: sum.cache_read.counted,
                    cache_write: sum.cache_write.counted,
                },
                counters,
                disjoint,
                convention: sum.convention,
                disjoint_missing: sum.disjoint_missing,
                tokens: any_tokens.then_some(tokens),
                money,
                list_price_estimate: sum.estimate.total(figures, scope_complete, &units),
                money_missing_sessions: figures - sum.money_sessions,
                money_unpriced_sessions: sum.money_unpriced_sessions,
                cost_coverage: sum.cost_coverage,
                harness,
                basis: sum.basis,
                sessions: sum.sessions,
                figures,
                spans: sum.spans,
                runs: sum.runs,
                coverage,
                overlap,
                complete,
                models: sum.models.into_iter().collect(),
                notes: sum.notes.into_iter().collect(),
            }
        })
        .collect()
}

/// Each accounting basis's partitions added across harnesses through the
/// disjoint categories. Partitions of different bases are never combined. A
/// harness's unmeasured runs already withhold its own partitions' completeness,
/// so they qualify the totals that contain that harness. They also qualify
/// every other total whose basis tapes says the harness can produce, since the
/// run may have belonged to it. A harness tapes declares no basis for may
/// belong to any total.
fn across_harnesses(
    totals: &[HarnessTotal],
    produces: &dyn Fn(&str) -> Vec<AccountingBasis>,
) -> Vec<TokenTotal> {
    let mut bases: BTreeMap<&'static str, Vec<&HarnessTotal>> = BTreeMap::new();
    for total in totals.iter().filter(|total| total.sessions > 0) {
        bases
            .entry(basis_label(total.basis))
            .or_default()
            .push(total);
    }
    let mut unmeasured: BTreeMap<&String, usize> = BTreeMap::new();
    for total in totals {
        // Every partition of a harness counts all of that harness's runs.
        let count = unmeasured.entry(&total.harness).or_default();
        *count = (*count).max(total.coverage.unmeasured_runs);
    }
    let unmeasured: Vec<_> = unmeasured
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .map(|(harness, count)| (harness, produces(harness), count))
        .collect();
    let mut token_totals: Vec<TokenTotal> = bases
        .into_values()
        .map(|parts| {
            let categories: Vec<_> = parts.iter().map(|part| &part.disjoint).collect();
            let categories = DisjointCounters::combine(&categories);
            let mut missing = BTreeMap::new();
            for (name, count) in parts.iter().flat_map(|part| &part.disjoint_missing) {
                *missing.entry(*name).or_default() += count;
            }
            let notes: BTreeSet<_> = parts
                .iter()
                .flat_map(|part| part.notes.iter().cloned())
                .collect();
            TokenTotal {
                basis: parts[0].basis,
                harnesses: parts.iter().map(|part| part.harness.clone()).collect(),
                conventions: parts
                    .iter()
                    .filter_map(|part| Some((part.harness.clone(), part.convention?)))
                    .collect(),
                sessions: parts.iter().map(|part| part.sessions).sum(),
                runs: parts.iter().map(|part| part.runs).sum(),
                unmeasured_runs: parts.iter().map(|part| part.coverage.unmeasured_runs).sum(),
                complete: categories.complete(),
                categories,
                missing,
                notes: notes.into_iter().collect(),
            }
        })
        .collect();
    for total in &mut token_totals {
        let possible: usize = unmeasured
            .iter()
            .filter(|(harness, produced, _)| {
                !total.harnesses.contains(harness)
                    && (produced.is_empty()
                        || total.basis.is_none_or(|basis| produced.contains(&basis)))
            })
            .map(|(_, _, count)| count)
            .sum();
        total.qualify_unmeasured(possible);
    }
    token_totals
}

/// The fleet view as text: one line per harness total, overall and per group.
pub fn render_fleet_usage(fleet: &FleetUsage) -> String {
    let runs: usize = fleet.totals.iter().map(|total| total.runs).sum();
    let mut text = format!(
        "usage: {runs} runs over {} backend sessions, each session counted once; a shared session counts its selected runs' own spans{}\n",
        fleet.sessions.len(),
        match &fleet.selection.window {
            Some(window) => format!(
                "; unshared sessions count whole, including consumption outside the window; runs live or ended since {}",
                window
                    .since
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ),
            None => String::new(),
        }
    );
    if fleet.selection.possibly_incomplete {
        text.push_str(
            "selection: possibly incomplete; unreadable runs could not be matched to filters\n",
        );
    }
    for total in &fleet.totals {
        text.push_str(&render_total(total, ""));
    }
    for total in &fleet.token_totals {
        text.push_str(&render_token_total(total, ""));
    }
    for session in &fleet.sessions {
        text.push_str(&render_run_usage(&RunUsage {
            observation: session.usage.observation,
            reason: session.usage.reason.clone(),
            harness: session.harness.clone(),
            session_id: Some(session.session_id.clone()),
            scope: session.usage.scope.clone(),
            measurement: session.usage.measurement.clone(),
            run_span: None,
            run_span_reason: session.usage.split_reason,
            split: session.usage.split.clone(),
        }));
        text.push('\n');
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
        for total in &group.token_totals {
            text.push_str(&render_token_total(total, "  "));
        }
    }
    for entry in &fleet.unmeasured {
        text.push_str(&format!(
            "unmeasured: {} ({}): {}\n",
            entry.handle,
            entry.harness.as_deref().unwrap_or("harness unestablished"),
            entry.reason
        ));
    }
    text
}

fn render_token_total(total: &TokenTotal, indent: &str) -> String {
    let categories = &total.categories;
    let mut parts = vec![format!(
        "tokens across {} ({}): {} session{}",
        total.harnesses.join("+"),
        basis_label(total.basis),
        total.sessions,
        if total.sessions == 1 { "" } else { "s" },
    )];
    parts.extend(render_named(&[
        ("uncached_input", &categories.uncached_input),
        ("cache_read", &categories.cache_read),
        ("cache_write", &categories.cache_write),
        ("output", &categories.output),
        ("reasoning", &categories.reasoning),
        ("total", &categories.total),
    ]));
    parts.extend(
        total
            .conventions
            .iter()
            .map(|(harness, convention)| format!("{harness} {}", convention_label(convention))),
    );
    parts.extend(
        total
            .missing
            .iter()
            .map(|(name, sessions)| format!("{name} undetermined in {sessions}")),
    );
    parts.extend(total.notes.iter().cloned());
    parts.push(if total.complete {
        "complete".to_owned()
    } else {
        "incomplete".to_owned()
    });
    format!("{indent}{}\n", parts.join(" · "))
}

/// The name tapes gives a value on the wire.
fn wire_label<T: Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|wire| wire.as_str().map(str::to_owned))
        .unwrap_or_default()
}

fn convention_label(convention: &TokenConvention) -> String {
    let wire = serde_json::to_value(convention).unwrap_or_default();
    format!(
        "input {}, output {}",
        wire["input"].as_str().unwrap_or("unestablished"),
        wire["output"].as_str().unwrap_or("unestablished")
    )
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
    if total.spans > 0 {
        parts.push(format!(
            "{} run span{} of shared sessions",
            total.spans,
            if total.spans == 1 { "" } else { "s" }
        ));
    }
    parts.push(basis_label(total.basis).to_owned());
    parts.extend(render_counters(&total.counters));
    for money in &total.money {
        let amount = match (money.amount, money.known_subtotal) {
            (Some(value), _) => format!("{value} (complete)"),
            (_, Some(value)) => format!(
                "{value} (known subtotal; incomplete; {} missing)",
                money.missing
            ),
            _ => format!(
                "at least {} · {} (overlap unresolved; {} missing)",
                money.at_least,
                money.at_most.map_or_else(
                    || "upper bound unestablished".to_owned(),
                    |max| format!("at most {max}")
                ),
                money.missing
            ),
        };
        parts.push(format!(
            "{} {} {amount}",
            kind_label(&money.kind),
            money.currency
        ));
    }
    if let Some(estimate) = &total.list_price_estimate {
        let amount = match (estimate.amount, estimate.known_subtotal) {
            (Some(value), _) => format!("{value} (complete)"),
            (_, Some(value)) => format!(
                "{value} (known subtotal; incomplete; {} missing)",
                estimate.missing
            ),
            _ => format!(
                "at least {} · {} ({} missing)",
                estimate.at_least,
                estimate.at_most.map_or_else(
                    || "upper bound unestablished".to_owned(),
                    |max| format!("at most {max}")
                ),
                estimate.missing
            ),
        };
        parts.push(format!(
            "list-price estimate {} {amount}",
            estimate.currency
        ));
    }
    let figures = if total.spans > 0 {
        "figures"
    } else {
        "sessions"
    };
    let unmeasured = total.money_missing_sessions - total.money_unpriced_sessions;
    if unmeasured > 0 {
        parts.push(format!("money unmeasured in {unmeasured} {figures}"));
    }
    if total.money_unpriced_sessions > 0 {
        parts.push(format!(
            "money unpriced in {} {figures}",
            total.money_unpriced_sessions
        ));
    }
    if let Some(overlap) = &total.overlap {
        if let Some(disjointness) = &overlap.disjointness {
            parts.push(format!("sessions disjoint {}", wire_label(disjointness)));
        }
        for group in &overlap.related {
            parts.push(format!(
                "overlap group of {} sessions by {} (bounded)",
                group.sessions.len(),
                group
                    .evidence
                    .iter()
                    .map(wire_label)
                    .collect::<Vec<_>>()
                    .join("+")
            ));
        }
    }
    parts.extend(total.notes.iter().cloned());
    parts.push(if total.complete {
        "complete".to_owned()
    } else {
        "incomplete".to_owned()
    });
    format!("{indent}{}\n", parts.join(" · "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_tapes_core::model::{Session, SourceBound, SourceDescriptor, Transcript, Truncation};
    use serde_json::json;

    fn view() -> UsageView {
        let session: Session = serde_json::from_value(json!({
            "id":"fixture-session", "source":SourceDescriptor::installed("claude", "/private/recording.jsonl"),
            "tokens":{"input":10,"output":20,"reasoning":3,"cache_read":0,"cache_write":0},
            "cost":{"usd":0.5}, "accounting":{"basis":"recorded-total","coverage":"session"}
        })).unwrap();
        let mut view = agent_tapes_core::usage::usage(&Transcript::new(
            session,
            vec![],
            Truncation::default(),
            None,
            vec![],
        ));
        // A harness-written total is one event that recorded every counter.
        view.measurement_coverage = [
            "input",
            "output",
            "reasoning",
            "cache_read",
            "cache_write",
            "cost",
        ]
        .into_iter()
        .map(|counter| {
            (
                counter.to_owned(),
                MeasurementCoverage {
                    measured: 1,
                    ..MeasurementCoverage::default()
                },
            )
        })
        .collect();
        view
    }

    #[test]
    fn zero_money_uses_evidence_for_each_session_and_model_projection() {
        for positive_model in [false, true] {
            let mut view = view();
            view.tokens = None;
            view.cost = Some(Cost { usd: 0.0 });
            view.by_model = Some(vec![agent_tapes_core::usage::ModelUsage {
                list_price_estimate: None,
                model: "fixture-model".to_owned(),
                variant: None,
                tokens: positive_model.then_some(Tokens {
                    input: Some(11),
                    output: None,
                    reasoning: None,
                    cache_read: None,
                    cache_write: None,
                }),
                cost: Some(Cost { usd: 0.0 }),
                cost_coverage: None,
                request_count: None,
                measurement_coverage: BTreeMap::new(),
                measurement_incomplete: Vec::new(),
                measurement_completeness: MeasurementCompleteness::default(),
                cache_write_by_ttl: None,
            }]);
            let measurement = measurement("claude", view);
            assert!(measurement.money.is_empty(), "{measurement:?}");
            assert!(measurement.models[0].money.is_none(), "{measurement:?}");
            let value = serde_json::to_value(measurement).unwrap();
            let status = if positive_model {
                "unpriced"
            } else {
                "unmeasured"
            };
            assert_eq!(value["money_status"], status);
            assert_eq!(value["models"][0]["money_status"], status);
        }
    }

    #[test]
    fn an_assistant_turn_without_request_usage_cannot_witness_a_zero_price() {
        let mut view = view();
        view.cost = Some(Cost { usd: 0.0 });
        view.tokens = Some(Tokens {
            input: Some(0),
            output: Some(0),
            reasoning: Some(0),
            cache_read: Some(0),
            cache_write: Some(0),
        });
        view.turns.assistant = 1;
        assert_eq!(
            measurement("claude", view).money_status,
            MoneyStatus::Unmeasured
        );
    }

    #[test]
    fn a_zero_estimate_requires_a_witnessed_request_and_all_zero_counters() {
        for witnessed in [false, true] {
            let mut view = view();
            view.cost = Some(Cost { usd: 0.0 });
            view.tokens = Some(Tokens {
                input: Some(0),
                output: Some(0),
                reasoning: Some(0),
                cache_read: Some(0),
                cache_write: Some(0),
            });
            view.by_model = Some(vec![agent_tapes_core::usage::ModelUsage {
                list_price_estimate: None,
                model: "fixture-model".to_owned(),
                variant: None,
                tokens: view.tokens.clone(),
                cost: Some(Cost { usd: 0.0 }),
                cost_coverage: None,
                request_count: Some(usize::from(witnessed)),
                measurement_coverage: BTreeMap::new(),
                measurement_incomplete: Vec::new(),
                measurement_completeness: MeasurementCompleteness::default(),
                cache_write_by_ttl: None,
            }]);
            let measurement = measurement("claude", view);
            assert_eq!(measurement.money.is_empty(), !witnessed);
            if witnessed {
                assert_eq!(measurement.money[0].amount, 0.0);
                assert!(measurement.money[0].complete);
            }
        }
        let mut view = view();
        view.cost = Some(Cost { usd: 0.0 });
        view.tokens = Some(Tokens {
            input: Some(0),
            output: Some(0),
            reasoning: None,
            cache_read: Some(0),
            cache_write: Some(0),
        });
        view.turns.assistant = 1;
        view.by_model = Some(vec![agent_tapes_core::usage::ModelUsage {
            list_price_estimate: None,
            model: "fixture-model".to_owned(),
            variant: None,
            tokens: view.tokens.clone(),
            cost: Some(Cost { usd: 0.0 }),
            cost_coverage: None,
            request_count: Some(1),
            measurement_coverage: BTreeMap::new(),
            measurement_incomplete: Vec::new(),
            measurement_completeness: MeasurementCompleteness::default(),
            cache_write_by_ttl: None,
        }]);
        assert_eq!(
            measurement("claude", view).money_status,
            MoneyStatus::Unmeasured
        );
    }

    #[test]
    fn unknown_component_usage_cannot_support_a_session_zero() {
        let mut view = view();
        view.cost = Some(Cost { usd: 0.0 });
        view.tokens = Some(Tokens {
            input: Some(0),
            output: Some(0),
            reasoning: Some(0),
            cache_read: Some(0),
            cache_write: Some(0),
        });
        view.by_model = Some(vec![agent_tapes_core::usage::ModelUsage {
            list_price_estimate: None,
            model: "unknown".to_owned(),
            variant: None,
            tokens: None,
            cost: Some(Cost { usd: 0.0 }),
            cost_coverage: None,
            request_count: Some(1),
            measurement_coverage: BTreeMap::new(),
            measurement_incomplete: Vec::new(),
            measurement_completeness: MeasurementCompleteness::default(),
            cache_write_by_ttl: None,
        }]);
        assert_eq!(
            measurement("claude", view).money_status,
            MoneyStatus::Unmeasured
        );
    }

    #[test]
    fn a_positive_model_price_prevents_a_complete_session_zero() {
        let mut view = view();
        view.cost = Some(Cost { usd: 0.0 });
        view.tokens = Some(Tokens {
            input: Some(0),
            output: Some(0),
            reasoning: Some(0),
            cache_read: Some(0),
            cache_write: Some(0),
        });
        view.by_model = Some(vec![agent_tapes_core::usage::ModelUsage {
            list_price_estimate: None,
            model: "healthy".to_owned(),
            variant: None,
            tokens: None,
            cost: Some(Cost { usd: 0.5 }),
            cost_coverage: None,
            request_count: Some(1),
            measurement_coverage: BTreeMap::new(),
            measurement_incomplete: Vec::new(),
            measurement_completeness: MeasurementCompleteness::default(),
            cache_write_by_ttl: None,
        }]);
        let measurement = measurement("claude", view);
        assert!(measurement.money.is_empty());
        assert_eq!(measurement.money_status, MoneyStatus::Unpriced);
        assert_eq!(measurement.models[0].money.as_ref().unwrap().amount, 0.5);
    }

    #[test]
    fn an_unmeasured_model_price_does_not_hide_a_healthy_model_price() {
        let mut view = view();
        view.cost = Some(Cost { usd: 0.0 });
        view.by_model = Some(vec![
            agent_tapes_core::usage::ModelUsage {
                list_price_estimate: None,
                model: "unknown".to_owned(),
                variant: None,
                tokens: None,
                cost: Some(Cost { usd: 0.0 }),
                cost_coverage: None,
                request_count: None,
                measurement_coverage: BTreeMap::new(),
                measurement_incomplete: Vec::new(),
                measurement_completeness: MeasurementCompleteness::default(),
                cache_write_by_ttl: None,
            },
            agent_tapes_core::usage::ModelUsage {
                list_price_estimate: None,
                model: "healthy".to_owned(),
                variant: None,
                tokens: view.tokens.clone(),
                cost: Some(Cost { usd: 0.5 }),
                cost_coverage: None,
                request_count: Some(1),
                measurement_coverage: BTreeMap::new(),
                measurement_incomplete: Vec::new(),
                measurement_completeness: MeasurementCompleteness::default(),
                cache_write_by_ttl: None,
            },
        ]);
        let measurement = measurement("claude", view);
        assert_eq!(measurement.money_status, MoneyStatus::Unpriced);
        assert!(measurement.money.is_empty());
        assert!(measurement.models[0].money.is_none());
        assert_eq!(measurement.models[1].money.as_ref().unwrap().amount, 0.5);
    }

    #[test]
    fn bounds_and_notes_withhold_category_and_money_completeness() {
        for gap in ["flag", "bound", "note", "unrecognized"] {
            let mut view = view();
            match gap {
                "flag" => view.truncated = true,
                "bound" => view
                    .truncation
                    .source
                    .push(SourceBound::FileTail { bytes: 10 }),
                "unrecognized" => view
                    .measurement_completeness
                    .qualify_all(MeasurementReason::UnrecognizedUsage),
                _ => view
                    .notes
                    .push("cannot read /private/recording.jsonl".to_owned()),
            }
            let measurement = measurement("claude", view);
            assert!(!measurement.source_complete);
            assert!(!measurement.counters.input.complete);
            assert!(!measurement.money[0].complete);
            assert_eq!(measurement.counters.input.known_subtotal, Some(10));
            assert!(measurement.counters.input.at_most.is_none());
            assert!(!serde_json::to_string(&measurement)
                .unwrap()
                .contains("/private/"));
        }
    }

    #[test]
    fn counter_overflow_withholds_amount_subtotal_and_upper_bound() {
        let mut sum = Sum::default();
        for (session, value) in [(0, u64::MAX), (1, 1)] {
            sum.add(
                session,
                &Counter {
                    amount: Some(value),
                    known_subtotal: Some(value),
                    at_least: Some(value),
                    at_most: Some(value),
                    counted: 1,
                    missing: 0,
                    complete: true,
                },
            );
        }
        let counter = sum.counter(2, true, &[]);
        assert!(!counter.complete);
        assert!(counter.amount.is_none());
        assert!(counter.known_subtotal.is_none());
        assert!(counter.at_most.is_none());
        assert_eq!(counter.at_least, Some(u64::MAX));
    }

    fn counter(value: u64, complete: bool) -> Counter {
        Counter {
            amount: complete.then_some(value),
            known_subtotal: Some(value),
            at_least: Some(value),
            at_most: complete.then_some(value),
            counted: 1,
            missing: 0,
            complete,
        }
    }

    #[test]
    fn a_convention_that_counts_cache_in_input_maps_onto_disjoint_categories() {
        let mut view = view();
        view.tokens = Some(Tokens {
            input: Some(100),
            output: Some(20),
            reasoning: Some(3),
            cache_read: Some(40),
            cache_write: Some(0),
        });
        view.disjoint = Some(DisjointTokens::from_native(
            view.tokens.as_ref().unwrap(),
            TokenConvention::of("codex").unwrap(),
            None,
        ));
        let measurement = measurement("codex", view);
        let categories = measurement.disjoint.unwrap().categories;
        assert_eq!(categories.uncached_input.amount, Some(60));
        assert_eq!(categories.cache_read.amount, Some(40));
        assert_eq!(categories.total.amount, Some(120));
    }

    #[test]
    fn a_category_derived_from_an_incomplete_native_counter_is_a_known_subtotal() {
        let mut view = view();
        view.accounting = Some(Accounting {
            basis: AccountingBasis::SummedRequests,
            coverage: AccountingCoverage::Session,
            selection: None,
        });
        // Two summed requests, one of which recorded no input.
        view.measurement_coverage.insert(
            "input".to_owned(),
            MeasurementCoverage {
                measured: 1,
                missing: 1,
                unpriced: 0,
            },
        );
        view.measurement_completeness
            .qualify("input", MeasurementReason::MissingCounter);
        view.disjoint = Some(
            DisjointTokens::from_native(
                view.tokens.as_ref().unwrap(),
                TokenConvention::of("claude").unwrap(),
                None,
            )
            .with_completeness(&view.measurement_completeness),
        );
        let measurement = measurement("claude", view);
        assert!(!measurement.counters.input.complete);
        assert_eq!(measurement.counters.input.missing, 1);
        assert_eq!(measurement.incomplete["input"], ["missing-counter"]);
        let categories = measurement.disjoint.unwrap().categories;
        assert_eq!(categories.uncached_input.known_subtotal, Some(10));
        assert!(!categories.uncached_input.complete);
        assert!(categories.uncached_input.amount.is_none());
        assert!(categories.total.amount.is_none());
    }

    #[test]
    fn a_counter_reason_qualifies_only_its_counter_and_a_read_reason_every_one() {
        let mut view = view();
        view.measurement_completeness
            .qualify("input", MeasurementReason::MissingCounter);
        let counters = measurement("claude", view.clone()).counters;
        assert!(!counters.input.complete);
        assert!(counters.output.complete && counters.cache_read.complete);

        view.measurement_completeness
            .qualify_all(MeasurementReason::StoppedAttempt);
        let measurement = measurement("claude", view);
        assert!(!measurement.counters.output.complete);
        assert!(!measurement.source_complete);
        assert!(measurement.money.iter().all(|money| !money.complete));
        assert_eq!(measurement.incomplete["cost"], ["stopped-attempt"]);
    }

    #[test]
    fn combined_counters_keep_overlap_and_absence_visible() {
        let overlapping = Counter {
            known_subtotal: None,
            amount: None,
            at_most: None,
            complete: false,
            ..counter(5, false)
        };
        let exact = counter(7, true);
        let combined = combine_counters(&[&overlapping, &exact]);
        assert_eq!(combined.at_least, Some(12));
        assert!(combined.known_subtotal.is_none());
        assert!(combined.amount.is_none() && combined.at_most.is_none());
        let unrecorded = Counter {
            counted: 0,
            missing: 1,
            ..counter(0, false)
        };
        let unrecorded = Counter {
            known_subtotal: None,
            at_least: None,
            ..unrecorded
        };
        let combined = combine_counters(&[&exact, &unrecorded]);
        assert_eq!(combined.known_subtotal, Some(7));
        assert!(combined.at_most.is_none() && !combined.complete);
        assert_eq!(combined.missing, 1);
        let exact_sum = combine_counters(&[&exact, &counter(1, true)]);
        assert_eq!(exact_sum.amount, Some(8));
        let overflow = combine_counters(&[&counter(u64::MAX, true), &counter(1, true)]);
        assert!(overflow.amount.is_none() && overflow.known_subtotal.is_none());
        assert!(!overflow.complete);
        assert_eq!(overflow.at_least, Some(u64::MAX));
    }
}

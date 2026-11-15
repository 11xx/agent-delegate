//! Contract tests for the guide: the map bare `agent-delegate` prints and
//! the topics behind `agent-delegate guide`.

#[path = "common/slice_guard.rs"]
mod slice_guard;
use std::process::Command;

fn raw_stdout(arguments: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(arguments)
        .output()
        .expect("run agent-delegate");
    assert!(output.status.success(), "{arguments:?}: {output:?}");
    String::from_utf8(output.stdout).expect("guide is valid UTF-8")
}

/// The map and every topic: what a reader who follows every route has read.
fn guide() -> String {
    let text = raw_stdout(&[]) + &raw_stdout(&["guide", "--all"]);
    // Line wrapping is not part of the contract; compare single-spaced text.
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The topic names the index routes to.
fn topics() -> Vec<String> {
    raw_stdout(&["guide"])
        .lines()
        .filter_map(|line| line.trim().strip_prefix("agent-delegate guide "))
        .filter_map(|rest| rest.split_whitespace().next())
        .filter(|name| !name.starts_with('-'))
        .map(str::to_owned)
        .collect()
}

/// Bare `agent-delegate` prints a map short enough to be read whole, and its
/// opening says so and names where the depth is. Rejects a guide so long that
/// a reader cuts it with `head` and never learns what the rest held.
#[test]
fn the_bare_map_is_bounded_and_says_where_the_depth_is() {
    let map = raw_stdout(&[]);
    assert!(map.lines().count() <= 80, "{} lines", map.lines().count());
    assert!(map.len() <= 6_144, "{} bytes", map.len());
    let opening: String = map.lines().take(9).collect::<Vec<_>>().join("\n");
    assert!(opening.contains("read all of it"), "{opening}");
    assert!(opening.contains("`agent-delegate guide`"), "{opening}");
    assert!(opening.contains("--help"), "{opening}");
}

/// `agent-delegate guide` lists every topic and each prints within its bound;
/// `--all` holds each exactly as it prints alone. Rejects an index naming a
/// topic that does not print, a topic too long to be one read, and a full
/// print that drops or alters one.
#[test]
fn the_guide_index_routes_to_bounded_topics_and_all_holds_them() {
    let topics = topics();
    assert!(topics.len() >= 15, "{topics:?}");
    let whole = raw_stdout(&["guide", "--all"]);
    for topic in &topics {
        let body = raw_stdout(&["guide", topic]);
        assert!(!body.is_empty(), "agent-delegate guide {topic} is empty");
        assert!(
            body.len() <= 16_384,
            "guide {topic} prints {} bytes",
            body.len()
        );
        assert!(whole.contains(&body), "--all lacks `{topic}`");
    }
}

/// An unknown topic is misuse, and the refusal lists the topics that exist.
/// Rejects a silent empty answer or a dump of the whole guide.
#[test]
fn an_unknown_guide_topic_is_refused_with_the_topic_names() {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["guide", "no-such-topic"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let refusal = String::from_utf8_lossy(&output.stderr);
    assert!(refusal.contains("completion"), "{refusal}");
    assert!(refusal.contains("admission"), "{refusal}");
}

/// `--search` finds text whatever its case, in topics and in command help,
/// and answers with routes and a few lines each. Rejects a search that misses
/// a command's help, and one that prints a matching topic whole.
#[test]
fn guide_search_lists_routes_without_printing_them_whole() {
    let found = raw_stdout(&["guide", "--search", "--NO-WAIT"]);
    assert!(
        found.contains("\nagent-delegate guide admission\n"),
        "{found}"
    );
    assert!(found.contains("\nagent-delegate run --help\n"), "{found}");
    assert!(
        found.len() < raw_stdout(&["guide", "admission"]).len(),
        "{found}"
    );
    let common = raw_stdout(&["guide", "--search", "handle"]);
    assert!(common.contains("more matching lines"), "{common}");
    let nothing = raw_stdout(&["guide", "--search", "zzz-no-such-text-zzz"]);
    assert!(
        nothing.contains("`agent-delegate guide` lists the topics"),
        "{nothing}"
    );
}

#[test]
fn guide_names_native_tasks_for_adapters_and_the_follow_up_shapes() {
    let guide = guide();
    for required in [
        "agent-delegate attach --caller-session SESSION --consumer NAME --follow",
        "agent-delegate follow HANDLE --consumer NAME",
        "exchange HANDLE [--tools] [--items N] [--before MARK | --after MARK] [--follow]",
        "--page prints agent-delegate-timeline/1 objects",
        "--json prints agent-delegate-exchange/1 lines",
        "It never acknowledges a consumer, holds a follow claim",
        "agent-delegate watch <HANDLE> --notify <SESSION-ID>",
        "run, resume, fork and rerun arm the recorded Codex caller's completion watch",
        "A local run dispatched from a Codex thread notifies that thread",
        "watch arms the same notification by hand for any local run",
        "A hosted run arms no watch and watch refuses it",
        "--no-watch skips the arm, for a caller that will collect synchronously with wait",
        "agent-delegate watch <HANDLE> --notify <SESSION-ID> --rearm",
        "agent-tapes-discovery at arm time",
        "incomplete discovery fail before arming",
        "Claude Code's adapter registers no task",
        "attach --results serves an adapter that hands results to its session itself",
        "settles it for the consumer as expired",
        "exactly one is offered a given result",
        "Codex, pi and OpenCode adapters register that process",
        "consumer acknowledgement and liveness claim",
        "resume in place while the cache is warm",
        "fork when two directions must run from one prefix",
        "agent-status is the authority",
        "Claude, Codex, and Pi report their non-interactive runs",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
}

#[test]
fn watch_help_uses_native_session_selection_and_names_delivery_limits() {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["watch", "--help"])
        .output()
        .expect("run watch help");
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).expect("help is valid UTF-8");
    assert!(help.contains("--notify <SESSION-ID>"));
    assert!(help.contains("unambiguous prefix"));
    assert!(help.contains("delivery supports Codex only"));
}

fn stdout_of(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(args)
        .output()
        .expect("run agent-delegate");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("output is valid UTF-8");
    stdout.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn collection_guide_and_help_document_caller_exits_and_retained_status() {
    let guide = guide();
    assert!(guide.contains("follow, wait-any and wait use the retained terminal kind"));
    assert!(guide.contains("cancelled, executor-lost and launch-failed, returns 126"));
    assert!(guide.contains("Legacy exit records without a kind use exited"));
    assert!(guide.contains("JSON status is the retained child status, not the caller exit"));
    for command in ["follow", "wait-any", "wait"] {
        let help = stdout_of(&[command, "--help"]);
        assert!(
            help.contains("126 for every other terminal kind"),
            "{command}: {help}"
        );
        assert!(
            help.contains("cancelled, executor-lost and launch-failed"),
            "{command}: {help}"
        );
        assert!(
            help.contains("legacy kindless records"),
            "{command}: {help}"
        );
        assert!(help.contains("JSON status remain"), "{command}: {help}");
    }
}

#[test]
fn computer_use_guide_describes_awaiting_context_as_the_queued_state() {
    let guide = stdout_of(&["computer-use"]);
    assert!(
        !guide.contains("reserved for a future"),
        "awaiting-context is a live state"
    );
    assert!(guide.contains("A queued follow-up waits as awaiting-context"));
}

#[test]
fn context_flags_advertise_only_what_they_accept() {
    for command in ["run", "resume", "fork"] {
        let help = stdout_of(&[command, "--help"]);
        assert!(help.contains("--context <FILE>"), "{command}: {help}");
        assert!(!help.contains("FILE|-"), "{command} advertises stdin");
    }
}

#[test]
fn the_guide_and_help_state_read_only_as_an_instruction_not_a_fence() {
    let guide = guide();
    for required in [
        "Default runs use unfenced access",
        "read-only instruction",
        "change no repository or configuration file",
        "journal entries (arc journal ...)",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
    let backends = stdout_of(&["backends"]);
    for text in [&guide, &backends] {
        // Recording views accept --tools; backend fences do not.
        let fences = text
            .replace("exchange HANDLE [--tools]", "")
            .replace("exchange --tools", "")
            .replace("follow HANDLE [--consumer NAME] [--tools]", "")
            .replace("follow --tools", "");
        assert!(!fences.contains("--tools"), "{text}");
        assert!(!text.contains("plan mode"), "{text}");
        assert!(!text.contains("<plan|"), "{text}");
    }
    for command in ["run", "resume", "fork", "rerun"] {
        let help = stdout_of(&[command, "--help"]);
        assert!(!help.contains("--tools"), "{command}: {help}");
        assert!(
            help.contains("read-only adds the read-only instruction"),
            "{command}: {help}"
        );
    }
}

#[test]
fn readme_and_guide_agree_on_follow_up_batching_and_explicit_supersession() {
    let guide = guide();
    let readme = include_str!("../docs/manual.md");
    let section = readme
        .split("### `follow-up`")
        .nth(1)
        .unwrap()
        .split("### `events`")
        .next()
        .unwrap();
    let section = section.split_whitespace().collect::<Vec<_>>().join(" ");
    for required in [
        "submission order",
        "--supersedes",
        "command ID",
        "superseded",
        "superseded_by",
        "command_ids",
        "accepted",
        "applied",
        "rejected",
    ] {
        assert!(
            section.contains(required),
            "manual follow-up section is missing {required:?}"
        );
    }
    for required in [
        "submission order",
        "--supersedes replaces only its named queued command",
        "outcome superseded",
        "superseded_by",
        "ordered command_ids",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
    assert!(!section.contains("A later follow-up replaces it"));
}

#[test]
fn launch_help_and_guide_describe_stdin_prompt_transport() {
    let guide = guide();
    assert!(guide.contains(
        "Claude batches use stream-json input, Pi batches use RPC input and OpenCode batches use plain-text stdin, all without a prompt argument"
    ));
    let backends = stdout_of(&["backends"]);
    assert!(backends.contains("Prompts use stdin with no prompt argument at every size"));
    assert!(
        backends.contains("Prompts use plain-text stdin with no message argument at every size")
    );
    assert!(!backends.contains("64 KiB (65536 UTF-8 bytes)"));
    for command in ["run", "resume", "fork", "rerun", "follow-up"] {
        let help = stdout_of(&[command, "--help"]);
        assert!(help.contains("Ordinary local Codex, Claude and Pi runs use live input by default"));
        assert!(
            help.contains("Prompts use stdin with no prompt argument at every size"),
            "{command}: {help}"
        );
        assert!(
            help.contains("ordered follow-up batches and computer-use runtime context"),
            "{command}: {help}"
        );
    }
}

#[test]
fn guide_and_help_name_the_arc_journal_subject_and_executor_binding() {
    let guide = guide();
    for required in [
        "--arc [--change CHANGE | --journal FILE]",
        "arc run bind DISPATCH --executor-harness BACKEND --executor-session SESSION --handle HANDLE [--forked-from SESSION]",
        "is its own dispatch and bind and inherits the parent's subject",
        "The supervisor records arc run end as it writes the exit record",
        "main checkout recorded at dispatch",
        "keeps no claim",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
    for command in ["run", "resume", "fork"] {
        let help = stdout_of(&[command, "--help"]);
        assert!(
            help.contains("--journal <FILE>") && help.contains("<journal-dir>::<file>"),
            "{command} --help is missing --journal: {help}"
        );
        assert!(
            help.contains("--forked-from") && help.contains("recorded origin session"),
            "{command} --help is missing fork binding: {help}"
        );
        assert!(
            help.contains("record the run's end when it exits"),
            "{command} --help is missing the end ceremony: {help}"
        );
    }
}

#[test]
fn guide_and_help_describe_run_usage_and_the_fleet_totals() {
    let guide = guide();
    for required in [
        "A finished run's status --json, wait --json and follow summary carry usage",
        "the figures are the session's, never one run's own",
        "money is absent, never zero",
        "list --usage [--label LABEL] [--change CHANGE | --journal FILE] [--by label|change]",
        "agent-delegate-usage/3",
        "run_span, its own figure",
        "conserve split.session",
        "never summed across harnesses",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
    let help = stdout_of(&["list", "--help"]);
    for required in [
        "--usage",
        "--by <DIMENSION>",
        "--label <LABEL>",
        "--change <CHANGE>",
        "--journal <FILE>",
    ] {
        assert!(
            help.contains(required),
            "list --help is missing {required}: {help}"
        );
    }
    assert!(stdout_of(&["status", "--help"]).contains("the usage its backend session recorded"));
}

/// The text between `start` and `end` with line breaks folded to spaces.
fn between(text: &str, start: &str, end: &str) -> String {
    let from = text
        .find(start)
        .unwrap_or_else(|| panic!("missing {start:?}"))
        + start.len();
    let to = from
        + text[from..]
            .find(end)
            .unwrap_or_else(|| panic!("missing {end:?}"));
    text[from..to]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn guide_and_readme_list_every_measurement_reason_tapes_records() {
    use agent_tapes_core::measurement::MeasurementReason::*;
    let guide = guide();
    let lists = [
        (
            "guide",
            between(
                &guide,
                "the fixed reasons tapes records against it (",
                "), and a",
            ),
        ),
        (
            "manual",
            between(
                include_str!("../docs/manual.md"),
                "the fixed reasons tapes records\nagainst it: ",
                ". A counter absent",
            ),
        ),
    ];
    for reason in [
        MissingCounter,
        MissingPrice,
        Unpriced,
        StoppedAttempt,
        UnreadableRecord,
        UnrecognizedUsage,
        ReadWindow,
        SinceReset,
        UnestablishedScope,
        IncompleteAttribution,
        Undetermined,
    ] {
        for (name, list) in &lists {
            assert!(
                list.contains(reason.label()),
                "{name} reason list is missing {}: {list}",
                reason.label()
            );
        }
    }
}

#[test]
fn guide_and_help_name_pickup_as_the_third_follow_up_shape() {
    let guide = guide();
    for required in [
        "pick up from the recordings once the session cannot itself be resumed",
        "agent-delegate pickup [SESSION | --latest] [selectors] [--bundle DIR] --backend B",
        "--dry-run stops there and launches nothing",
        "collects scouts still running, launches only the lanes not covered and keeps the runs behind each output",
        "whose OS sandbox confines a Codex scout to the bundle",
        "--reconcile collects machine facts before any lane launches",
        "${XDG_CACHE_HOME:-$HOME/.cache}/agent-delegate/pickup/<harness>-<session>",
        "one reconciliation lane, `reconcile`, reads only",
        "--reconcile stays off by default",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
    let help = stdout_of(&["pickup", "--help"]);
    for required in [
        "cannot itself be resumed",
        "third follow-up shape beside resume and fork",
        "--dry-run stops there and launches nothing",
        "Exit 0 when every lane is covered",
    ] {
        assert!(
            help.contains(required),
            "pickup help is missing {required:?}"
        );
    }
}

#[test]
fn guide_teaches_picking_up_a_session_and_the_reread_rule() {
    let guide = guide();
    for required in [
        "PICK UP A SESSION",
        "agent-delegate pickup --latest --here --harness codex --backend",
        "Every operator-direction, side-effect, debt and question fact, and every claim of completion, approval or exposure, is reread at its reference with tapes locate --text-bytes",
        "Other kinds are reread when contradicted or cited",
        "pickup/reread/<kind>.jsonl: one {\"ref\",\"lane\"} object per line",
        "count_mismatch means its scout miscounted its own lines; it changes nothing",
        "does not resume implementation, approve, close a topic or discharge review debt",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
}

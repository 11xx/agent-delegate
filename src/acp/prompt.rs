//! Reading a prompt: its task, its directive and the brief a run is given.
//!
//! A prompt's text blocks are read in one pass, and a prompt whose text
//! exceeds [`PROMPT_LIMIT`] bytes is refused.
//!
//! T3 Code frames a delegated task's first prompt: the first text block
//! begins with `<t3_code_instructions>`, and after that block closes comes a
//! `<user_request>` block that ends the text block. In that framing the task
//! is the `<user_request>` body. In any other prompt no tag is special and
//! the task is the whole text, except that a second text block made up
//! entirely of `<runtime_info>` and `<pull_request_linking>` blocks, as T3
//! appends to later prompts, is left out.
//!
//! A directive is a line starting with `agent-delegate:` that is the task's
//! first non-empty line. Inside T3's framing, a first line that is exactly
//! T3's preamble, `Act as the <role> sub-agent for this task.` with a
//! one-word role, moves that place to the next non-empty line. A later line
//! is never a directive. The brief is the task without its directive line.

use std::path::Path;

use serde_json::Value;

use super::catalog::RouteId;

/// The most prompt text, in bytes, the front reads.
pub const PROMPT_LIMIT: usize = 1 << 20;
const INSTRUCTIONS_OPEN: &str = "<t3_code_instructions>";
const INSTRUCTIONS_CLOSE: &str = "</t3_code_instructions>";
const REQUEST_OPEN: &str = "<user_request>";
const REQUEST_CLOSE: &str = "</user_request>";
const TRAILERS: [&str; 2] = ["runtime_info", "pull_request_linking"];
const DIRECTIVE: &str = "agent-delegate:";

/// The flags a `run` directive may not carry: the route is chosen in the
/// client, and the front writes the brief.
pub const REFUSED_FLAGS: [&str; 9] = [
    "--profile",
    "--backend",
    "--variant",
    "--model",
    "--effort",
    "--provider",
    "--reason",
    "--operator-named",
    "--brief",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Directive {
    /// `agent-delegate: run <flags>`, with `run`'s own flags.
    Run(Vec<String>),
    /// `agent-delegate: handle <HANDLE>`.
    Handle(String),
    /// `agent-delegate: swarm <ID>`.
    Swarm(String),
}

/// The task a prompt carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    pub text: String,
    /// Whether the prompt came in T3's first-prompt framing.
    pub framed: bool,
}

/// A task split into its directive and its brief.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    pub directive: Option<Directive>,
    pub brief: String,
}

/// The task the text blocks of `prompt` carry, or the refusal an oversized
/// prompt earns.
pub fn task_text(prompt: &[Value]) -> Result<Task, String> {
    let texts: Vec<&str> = prompt
        .iter()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect();
    let size: usize = texts.iter().map(|text| text.len()).sum();
    if size > PROMPT_LIMIT {
        return Err(format!(
            "This prompt is {size} bytes; the front reads prompts of at most {PROMPT_LIMIT} bytes."
        ));
    }
    if let Some(body) = texts.first().and_then(|first| t3_request(first)) {
        return Ok(Task {
            text: body.trim().to_owned(),
            framed: true,
        });
    }
    let mut kept = texts;
    if kept.len() >= 2 && only_trailers(kept[1]) {
        kept.remove(1);
    }
    Ok(Task {
        text: kept.join("\n\n").trim().to_owned(),
        framed: false,
    })
}

/// The `<user_request>` body of a block in T3's first-prompt framing.
fn t3_request(block: &str) -> Option<&str> {
    let rest = block.strip_prefix(INSTRUCTIONS_OPEN)?;
    let (_, after) = rest.split_once(INSTRUCTIONS_CLOSE)?;
    after
        .trim_start()
        .strip_prefix(REQUEST_OPEN)?
        .trim_end()
        .strip_suffix(REQUEST_CLOSE)
}

/// Whether `block` is nothing but T3's trailing blocks.
fn only_trailers(block: &str) -> bool {
    let mut rest = block.trim();
    if rest.is_empty() {
        return false;
    }
    while !rest.is_empty() {
        let Some(tag) = TRAILERS
            .iter()
            .find(|tag| rest.starts_with(&format!("<{tag}>")))
        else {
            return false;
        };
        let close = format!("</{tag}>");
        let Some(at) = rest.find(&close) else {
            return false;
        };
        rest = rest[at + close.len()..].trim_start();
    }
    true
}

/// Whether `line` is exactly T3's preamble,
/// `Act as the <role> sub-agent for this task.` with a one-word role.
pub fn is_preamble(line: &str) -> bool {
    line.strip_prefix("Act as the ")
        .and_then(|rest| rest.strip_suffix(" sub-agent for this task."))
        .is_some_and(|role| !role.is_empty() && !role.contains(char::is_whitespace))
}

/// Split `task` into its directive and brief, or the refusal a malformed
/// directive earns.
pub fn parse_task(task: &Task) -> Result<Parsed, String> {
    let lines: Vec<&str> = task.text.split('\n').collect();
    let non_empty = |from: usize| (from..lines.len()).find(|&line| !lines[line].trim().is_empty());
    let candidate = match non_empty(0) {
        Some(first) if task.framed && is_preamble(lines[first]) => non_empty(first + 1),
        first => first,
    };
    let Some(at) = candidate.filter(|&line| lines[line].trim_start().starts_with(DIRECTIVE)) else {
        return Ok(Parsed {
            directive: None,
            brief: task.text.trim().to_owned(),
        });
    };
    let directive = parse_directive(lines[at].trim_start()[DIRECTIVE.len()..].trim())?;
    let mut rest = lines;
    let blank_before = at == 0 || rest[at - 1].trim().is_empty();
    let blank_after = rest.get(at + 1).is_some_and(|line| line.trim().is_empty());
    let end = if blank_before && blank_after {
        at + 1
    } else {
        at
    };
    rest.drain(at..=end);
    Ok(Parsed {
        directive: Some(directive),
        brief: rest.join("\n").trim().to_owned(),
    })
}

fn parse_directive(text: &str) -> Result<Directive, String> {
    let words = split_words(text).map_err(|error| format!("{DIRECTIVE} {text}: {error}"))?;
    let Some((verb, arguments)) = words.split_first() else {
        return Err(format!("{DIRECTIVE} needs a verb: run, handle or swarm"));
    };
    let single = |what: &str| match arguments {
        [one] => Ok(one.clone()),
        _ => Err(format!("{DIRECTIVE} {verb} takes exactly one {what}")),
    };
    match verb.as_str() {
        "run" => Ok(Directive::Run(arguments.to_vec())),
        "handle" => single("run handle").map(Directive::Handle),
        "swarm" => single("swarm id").map(Directive::Swarm),
        other => Err(format!(
            "unknown directive \"{DIRECTIVE} {other}\"; expected run, handle or swarm"
        )),
    }
}

/// Split `text` into words as a POSIX shell would, honouring single quotes,
/// double quotes and backslash escapes; nothing is expanded.
pub fn split_words(text: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        match character {
            ' ' | '\t' => {
                if let Some(done) = word.take() {
                    words.push(done);
                }
            }
            '\'' => {
                let current = word.get_or_insert_with(String::new);
                loop {
                    match characters.next() {
                        Some('\'') => break,
                        Some(quoted) => current.push(quoted),
                        None => return Err("unterminated single quote".into()),
                    }
                }
            }
            '"' => {
                let current = word.get_or_insert_with(String::new);
                loop {
                    match characters.next() {
                        Some('"') => break,
                        Some('\\') => match characters.next() {
                            Some(escaped @ ('"' | '\\' | '$' | '`')) => current.push(escaped),
                            Some(other) => {
                                current.push('\\');
                                current.push(other);
                            }
                            None => return Err("unterminated double quote".into()),
                        },
                        Some(quoted) => current.push(quoted),
                        None => return Err("unterminated double quote".into()),
                    }
                }
            }
            '\\' => match characters.next() {
                Some(escaped) => word.get_or_insert_with(String::new).push(escaped),
                None => return Err("trailing backslash".into()),
            },
            other => word.get_or_insert_with(String::new).push(other),
        }
    }
    words.extend(word);
    Ok(words)
}

/// Flags the front sets on every launch itself, which a directive may not
/// carry: the run's consumer of record and its launch receipt.
pub const FRONT_FLAGS: [&str; 2] = ["--consumer", "--receipt"];

/// The flags an unrouted front's `run` directive may not carry: the
/// selector still chooses the backend and profile, and nothing resolves a
/// variant, while a model, an effort, a provider and a reason go to the
/// backend as given.
pub const UNROUTED_REFUSED_FLAGS: [&str; 5] = [
    "--profile",
    "--backend",
    "--variant",
    "--operator-named",
    "--brief",
];

/// The first flag in `flags` a `run` directive may not carry because it
/// chooses the route or the brief; `unrouted`, the narrower set
/// [`UNROUTED_REFUSED_FLAGS`].
pub fn refused_flag(flags: &[String], unrouted: bool) -> Option<&'static str> {
    if unrouted {
        first_of(flags, &UNROUTED_REFUSED_FLAGS)
    } else {
        first_of(flags, &REFUSED_FLAGS)
    }
}

/// The first flag in `flags` the front sets itself.
pub fn front_flag(flags: &[String]) -> Option<&'static str> {
    first_of(flags, &FRONT_FLAGS)
}

fn first_of(flags: &[String], names: &[&'static str]) -> Option<&'static str> {
    flags.iter().find_map(|flag| {
        let name = flag.split_once('=').map_or(flag.as_str(), |(name, _)| name);
        names.iter().copied().find(|refused| *refused == name)
    })
}

/// `flags` without any `--label`, and the last label they named.
pub fn take_label(flags: &[String]) -> (Vec<String>, Option<String>) {
    let mut kept = Vec::new();
    let mut label = None;
    let mut words = flags.iter();
    while let Some(flag) = words.next() {
        if flag == "--label" {
            label = words.next().cloned();
        } else if let Some(value) = flag.strip_prefix("--label=") {
            label = Some(value.to_owned());
        } else {
            kept.push(flag.clone());
        }
    }
    (kept, label)
}

/// The `run` argument list, from `run` on, for `route` under `label`, with a
/// directive's other `flags` and the brief at `brief`.
pub fn run_arguments(route: &RouteId, label: &str, flags: &[String], brief: &Path) -> Vec<String> {
    let mut arguments = vec![
        "run".to_owned(),
        "--profile".to_owned(),
        route.profile.clone(),
        "--backend".to_owned(),
        route.backend.clone(),
    ];
    if let Some(variant) = &route.variant {
        arguments.extend(["--variant".to_owned(), variant.clone()]);
    }
    arguments.extend(["--label".to_owned(), label.to_owned()]);
    arguments.extend(flags.iter().cloned());
    arguments.extend(["--brief".to_owned(), brief.display().to_string()]);
    arguments
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_the_front_sets_are_found_in_a_directive() {
        let flags = |text: &str| -> Vec<String> { text.split(' ').map(str::to_owned).collect() };
        assert_eq!(
            front_flag(&flags("--label x --consumer t3:y")),
            Some("--consumer")
        );
        assert_eq!(front_flag(&flags("--receipt=/r.json")), Some("--receipt"));
        assert_eq!(front_flag(&flags("--label x --repo /r")), None);
    }
    use serde_json::json;

    fn text(blocks: &[&str]) -> Vec<Value> {
        blocks
            .iter()
            .map(|text| json!({"type": "text", "text": text}))
            .collect()
    }

    const RUNTIME: &str = "<runtime_info>In case you're asked: fixture.</runtime_info>\n\n<pull_request_linking>\nLink each PR.\n</pull_request_linking>";

    fn plain(text: &str) -> Task {
        Task {
            text: text.to_owned(),
            framed: false,
        }
    }

    fn framed(text: &str) -> Task {
        Task {
            text: text.to_owned(),
            framed: true,
        }
    }

    #[test]
    fn the_task_is_the_user_request_body_in_t3s_framing() {
        let prompt = text(&[
            "<t3_code_instructions>\n## Mode\nMentions </user_request> inline.\n</t3_code_instructions>\n\n<user_request>\nAct as the test sub-agent for this task.\n\nagent-delegate: run --label x\n\nDo the work.\n</user_request>",
            RUNTIME,
        ]);
        assert_eq!(
            task_text(&prompt).unwrap(),
            framed("Act as the test sub-agent for this task.\n\nagent-delegate: run --label x\n\nDo the work.")
        );
    }

    #[test]
    fn outside_t3s_framing_only_a_trailing_block_is_dropped() {
        assert_eq!(
            task_text(&text(&["Steer: keep going.", RUNTIME])).unwrap(),
            plain("Steer: keep going.")
        );
        let quoted = "See <user_request>\nagent-delegate: handle h\n</user_request>";
        assert_eq!(task_text(&text(&[quoted])).unwrap(), plain(quoted));
        let mixed = "<runtime_info>x</runtime_info>\nand my own words";
        assert_eq!(
            task_text(&text(&["first", mixed])).unwrap(),
            plain(&format!("first\n\n{mixed}"))
        );
        let unframed = "<t3_code_instructions>\nx\n</t3_code_instructions>\nno request block";
        assert_eq!(task_text(&text(&[unframed])).unwrap(), plain(unframed));
    }

    #[test]
    fn an_oversized_prompt_is_refused() {
        let error = task_text(&text(&[&"x".repeat(PROMPT_LIMIT + 1)])).unwrap_err();
        assert!(error.contains(&PROMPT_LIMIT.to_string()), "{error}");
    }

    #[test]
    fn only_t3s_exact_preamble_inside_its_framing_moves_the_directive() {
        let parsed = parse_task(&framed(
            "Act as the test sub-agent for this task.\n\nagent-delegate: run --label 'two words'\n\nDo it.",
        ))
        .unwrap();
        assert_eq!(
            parsed.directive,
            Some(Directive::Run(vec!["--label".into(), "two words".into()]))
        );
        assert_eq!(
            parsed.brief,
            "Act as the test sub-agent for this task.\n\nDo it."
        );
        for task in [
            plain("Act as the test sub-agent for this task.\nagent-delegate: handle h"),
            framed("Act as the test sub-agent for this task. Also more.\nagent-delegate: handle h"),
            framed("Act as the two word sub-agent for this task.\nagent-delegate: handle h"),
        ] {
            assert_eq!(parse_task(&task).unwrap().directive, None, "{task:?}");
        }
        let first = parse_task(&plain("agent-delegate: handle 20261114-abc\n")).unwrap();
        assert_eq!(
            first.directive,
            Some(Directive::Handle("20261114-abc".into()))
        );
        let later = parse_task(&plain("Do it.\nagent-delegate: run --label x")).unwrap();
        assert_eq!(later.directive, None);
        assert_eq!(later.brief, "Do it.\nagent-delegate: run --label x");
    }

    #[test]
    fn malformed_directives_are_refused() {
        assert!(parse_task(&plain("agent-delegate: fly"))
            .unwrap_err()
            .contains("unknown directive"));
        assert!(parse_task(&plain("agent-delegate: handle"))
            .unwrap_err()
            .contains("exactly one"));
        assert!(parse_task(&plain("agent-delegate: run --label 'open"))
            .unwrap_err()
            .contains("unterminated"));
        assert_eq!(
            parse_task(&plain("agent-delegate: swarm s1"))
                .unwrap()
                .directive,
            Some(Directive::Swarm("s1".into()))
        );
    }

    #[test]
    fn words_split_as_a_shell_would() {
        assert_eq!(
            split_words(r#"--a 'b c' "d \"e\"" f\ g --h=i"#).unwrap(),
            ["--a", "b c", "d \"e\"", "f g", "--h=i"]
        );
        assert_eq!(split_words("  ").unwrap(), Vec::<String>::new());
        assert_eq!(split_words("''").unwrap(), [""]);
    }

    #[test]
    fn route_flags_and_brief_are_refused() {
        for flag in ["--model", "--effort=high", "--brief", "--operator-named"] {
            let flags = vec!["--label".to_owned(), "x".to_owned(), flag.to_owned()];
            assert!(refused_flag(&flags, false).is_some(), "{flag}");
        }
        assert_eq!(refused_flag(&["--repo".into(), "/r".into()], false), None);
    }

    /// Unrouted, a directive names the model the backend runs, and still
    /// cannot name a variant nothing resolves or move the selector's
    /// backend.
    #[test]
    fn an_unrouted_directive_names_a_model_but_not_a_variant() {
        let flags = |text: &str| -> Vec<String> { text.split(' ').map(str::to_owned).collect() };
        assert_eq!(
            refused_flag(
                &flags("--model fixture-model --effort high --provider p --reason r"),
                true
            ),
            None
        );
        for flag in ["--variant", "--backend", "--profile", "--brief"] {
            assert_eq!(refused_flag(&flags(&format!("{flag} x")), true), Some(flag));
        }
    }

    #[test]
    fn a_directive_label_is_taken_out_of_the_flags() {
        let flags: Vec<String> = ["--arc", "--label", "a", "--label=b", "--repo", "/r"]
            .map(String::from)
            .to_vec();
        assert_eq!(
            take_label(&flags),
            (
                vec!["--arc".into(), "--repo".into(), "/r".into()],
                Some("b".into())
            )
        );
    }

    #[test]
    fn arguments_put_the_route_and_label_first_and_the_brief_last() {
        let route = RouteId::parse("codex/implement:deep").unwrap();
        assert_eq!(
            run_arguments(&route, "acp-1", &["--arc".into()], Path::new("/b.md")),
            [
                "run",
                "--profile",
                "implement",
                "--backend",
                "codex",
                "--variant",
                "deep",
                "--label",
                "acp-1",
                "--arc",
                "--brief",
                "/b.md"
            ]
        );
    }
}

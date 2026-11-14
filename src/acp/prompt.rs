//! Reading a prompt: its task, its directive and the brief a run is given.
//!
//! The task is the body of the first whole `<user_request>` block when the
//! prompt has one. Otherwise it is the prompt's text with every whole
//! `<t3_code_instructions>`, `<runtime_info>` and `<pull_request_linking>`
//! block removed. A whole block opens with its tag at the start of a line and
//! closes with its closing tag at the end of a line; a tag mentioned anywhere
//! else is task text.
//!
//! A directive is a line starting with `agent-delegate:` that is the task's
//! first non-empty line, or its first non-empty line after an opening
//! `Act as the <role> sub-agent ...` line. A later line is never a directive.
//! The brief is the task without its directive line.

use std::path::Path;

use serde_json::Value;

use super::catalog::RouteId;

const USER_REQUEST: &str = "user_request";
const WRAPPERS: [&str; 3] = [
    "t3_code_instructions",
    "runtime_info",
    "pull_request_linking",
];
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

/// A task split into its directive and its brief.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    pub directive: Option<Directive>,
    pub brief: String,
}

/// The task the text blocks of `prompt` carry.
pub fn task_text(prompt: &[Value]) -> String {
    let text = prompt
        .iter()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n\n");
    if let Some(body) = whole_blocks(&text, USER_REQUEST).first() {
        let lines: Vec<&str> = text.split('\n').collect();
        return block_body(&lines, body, USER_REQUEST).trim().to_owned();
    }
    let mut text = text;
    for tag in WRAPPERS {
        text = remove_blocks(&text, tag);
    }
    text.trim().to_owned()
}

/// The line spans, first and last inclusive, of the whole `tag` blocks in
/// `text`.
fn whole_blocks(text: &str, tag: &str) -> Vec<(usize, usize)> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let lines: Vec<&str> = text.split('\n').collect();
    let mut blocks = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let Some(rest) = lines[index].trim_start().strip_prefix(&open) else {
            index += 1;
            continue;
        };
        let end = if rest.trim_end().ends_with(&close) {
            Some(index)
        } else {
            (index + 1..lines.len()).find(|&line| lines[line].trim_end().ends_with(&close))
        };
        match end {
            Some(end) => {
                blocks.push((index, end));
                index = end + 1;
            }
            None => index += 1,
        }
    }
    blocks
}

fn block_body(lines: &[&str], (first, last): &(usize, usize), tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let joined = lines[*first..=*last].join("\n");
    let start = joined.find(&open).map_or(0, |at| at + open.len());
    let end = joined.rfind(&close).unwrap_or(joined.len());
    joined[start..end.max(start)].to_owned()
}

/// `text` without its whole `tag` blocks, each removal taking one of the
/// blank lines that separated the block from its neighbours.
fn remove_blocks(text: &str, tag: &str) -> String {
    let blocks = whole_blocks(text, tag);
    if blocks.is_empty() {
        return text.to_owned();
    }
    let mut lines: Vec<&str> = text.split('\n').collect();
    for (first, last) in blocks.into_iter().rev() {
        let blank_before = first == 0 || lines[first - 1].trim().is_empty();
        let blank_after = lines
            .get(last + 1)
            .is_some_and(|line| line.trim().is_empty());
        let end = if blank_before && blank_after {
            last + 1
        } else {
            last
        };
        lines.drain(first..=end);
    }
    lines.join("\n")
}

/// Whether `line` is the client's `Act as the <role> sub-agent ...` preamble.
pub fn is_act_as(line: &str) -> bool {
    let line = line.trim();
    line.starts_with("Act as ") && line.contains(" sub-agent")
}

/// Split `task` into its directive and brief, or the refusal a malformed
/// directive earns.
pub fn parse_task(task: &str) -> Result<Parsed, String> {
    let lines: Vec<&str> = task.split('\n').collect();
    let non_empty = |from: usize| (from..lines.len()).find(|&line| !lines[line].trim().is_empty());
    let candidate = match non_empty(0) {
        Some(first) if is_act_as(lines[first]) => non_empty(first + 1),
        first => first,
    };
    let Some(at) = candidate.filter(|&line| lines[line].trim_start().starts_with(DIRECTIVE)) else {
        return Ok(Parsed {
            directive: None,
            brief: task.trim().to_owned(),
        });
    };
    let directive = parse_directive(lines[at].trim_start()[DIRECTIVE.len()..].trim())?;
    let mut rest = lines.clone();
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

/// The first flag in `flags` a `run` directive may not carry.
pub fn refused_flag(flags: &[String]) -> Option<&'static str> {
    flags.iter().find_map(|flag| {
        let name = flag.split_once('=').map_or(flag.as_str(), |(name, _)| name);
        REFUSED_FLAGS
            .iter()
            .copied()
            .find(|refused| *refused == name)
    })
}

/// The `run` argument list, from `run` on, for `route` with a directive's
/// `flags` and the brief at `brief`.
pub fn run_arguments(route: &RouteId, flags: &[String], brief: &Path) -> Vec<String> {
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
    arguments.extend(flags.iter().cloned());
    arguments.extend(["--brief".to_owned(), brief.display().to_string()]);
    arguments
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text(blocks: &[&str]) -> Vec<Value> {
        blocks
            .iter()
            .map(|text| json!({"type": "text", "text": text}))
            .collect()
    }

    const RUNTIME: &str = "<runtime_info>In case you're asked: fixture.</runtime_info>\n\n<pull_request_linking>\nLink each PR.\n</pull_request_linking>";

    #[test]
    fn the_task_is_the_user_request_body() {
        let prompt = text(&[
            "<t3_code_instructions>\n## Mode\nMentions </user_request> inline.\n</t3_code_instructions>\n\n<user_request>\nAct as the test sub-agent for this task.\n\nagent-delegate: run --label x\n\nDo the work.\n</user_request>",
            RUNTIME,
        ]);
        assert_eq!(
            task_text(&prompt),
            "Act as the test sub-agent for this task.\n\nagent-delegate: run --label x\n\nDo the work."
        );
    }

    #[test]
    fn without_a_user_request_whole_wrapper_blocks_are_removed() {
        let prompt = text(&[
            "Steer: look at <runtime_info> handling.\nKeep going.",
            RUNTIME,
        ]);
        assert_eq!(
            task_text(&prompt),
            "Steer: look at <runtime_info> handling.\nKeep going."
        );
        let unclosed = text(&["<runtime_info> is the tag to edit\nand nothing closes it"]);
        assert_eq!(
            task_text(&unclosed),
            "<runtime_info> is the tag to edit\nand nothing closes it"
        );
        assert_eq!(task_text(&text(&["plain words"])), "plain words");
    }

    #[test]
    fn a_directive_is_first_or_first_after_act_as() {
        let parsed =
            parse_task("Act as the test sub-agent for this task.\n\nagent-delegate: run --label 'two words'\n\nDo it.")
                .unwrap();
        assert_eq!(
            parsed.directive,
            Some(Directive::Run(vec!["--label".into(), "two words".into()]))
        );
        assert_eq!(
            parsed.brief,
            "Act as the test sub-agent for this task.\n\nDo it."
        );

        let first = parse_task("agent-delegate: handle 20261114-abc\n").unwrap();
        assert_eq!(
            first.directive,
            Some(Directive::Handle("20261114-abc".into()))
        );

        let later = parse_task("Do it.\nagent-delegate: run --label x").unwrap();
        assert_eq!(later.directive, None);
        assert_eq!(later.brief, "Do it.\nagent-delegate: run --label x");
    }

    #[test]
    fn malformed_directives_are_refused() {
        assert!(parse_task("agent-delegate: fly")
            .unwrap_err()
            .contains("unknown directive"));
        assert!(parse_task("agent-delegate: handle")
            .unwrap_err()
            .contains("exactly one"));
        assert!(parse_task("agent-delegate: run --label 'open")
            .unwrap_err()
            .contains("unterminated"));
        assert_eq!(
            parse_task("agent-delegate: swarm s1").unwrap().directive,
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
            assert!(refused_flag(&flags).is_some(), "{flag}");
        }
        assert_eq!(refused_flag(&["--repo".into(), "/r".into()]), None);
    }

    #[test]
    fn arguments_put_the_route_first_and_the_brief_last() {
        let route = RouteId::parse("codex/implement:deep").unwrap();
        assert_eq!(
            run_arguments(&route, &["--arc".into()], Path::new("/b.md")),
            [
                "run",
                "--profile",
                "implement",
                "--backend",
                "codex",
                "--variant",
                "deep",
                "--arc",
                "--brief",
                "/b.md"
            ]
        );
    }
}

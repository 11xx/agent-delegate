//! The guide: what a caller needs before its first command, and the depth
//! behind it.
//!
//! Bare `agent-delegate` prints the map, which is bounded so that it is read
//! whole. `agent-delegate guide` indexes the topics and prints one at a time;
//! each topic is bounded too. Anything that is one command's contract stays in
//! that command's `--help`.

use anyhow::Result;
use clap::Command;

/// What bare `agent-delegate` prints.
pub const MAP: &str = include_str!("guide/map.txt");

/// The matching lines a search shows for one route before it only counts them.
const SEARCH_CONTEXT_LINES: usize = 3;

pub struct Topic {
    pub name: &'static str,
    pub summary: &'static str,
    pub body: &'static str,
}

pub struct Group {
    pub title: &'static str,
    pub topics: &'static [Topic],
}

macro_rules! topic {
    ($name:literal, $summary:literal) => {
        Topic {
            name: $name,
            summary: $summary,
            body: include_str!(concat!("guide/topics/", $name, ".txt")),
        }
    };
}

pub const GROUPS: &[Group] = &[
    Group {
        title: "Start a run and collect it",
        topics: &[
            topic!(
                "completion",
                "The order that ends in a completion: follow, wait, watch and notification"
            ),
            topic!(
                "follow",
                "Native tasks through attach and follow, and the lifecycle events they carry"
            ),
            topic!(
                "routing",
                "Routed and unrouted runs, and the routing setting"
            ),
            topic!(
                "delegation",
                "Review dispatch, directed routes, follow-up shapes and session liveness"
            ),
        ],
    },
    Group {
        title: "Read a run",
        topics: &[
            topic!(
                "exchange",
                "A run's conversation by position, prose or with tools, and the timeline reader"
            ),
            topic!(
                "events",
                "Ordered events, terminal kinds, acknowledgement and delivery records"
            ),
            topic!(
                "json",
                "What adapters read as JSON, usage figures and the dashboard"
            ),
        ],
    },
    Group {
        title: "Change a run",
        topics: &[
            topic!(
                "steer",
                "Input to a live run, and a follow-up queued for when it ends"
            ),
            topic!(
                "reroute",
                "Changing a live run's effort or model, and what a held reroute means"
            ),
        ],
    },
    Group {
        title: "What the host admits",
        topics: &[
            topic!(
                "admission",
                "The host queue, its order, its caps and the queued state"
            ),
            topic!(
                "memory",
                "Access modes, shell timeouts, memory limits and the pool"
            ),
        ],
    },
    Group {
        title: "Sessions, swarms and other fronts",
        topics: &[
            topic!(
                "pickup",
                "Recovering a session's work from its recordings with verified scouts"
            ),
            topic!(
                "swarm",
                "A durable queue of lanes under shared resource guards"
            ),
            topic!(
                "t3",
                "The ACP front: runs as threads of T3 Code, directives and Stop"
            ),
            topic!(
                "arc",
                "Recording a dispatch, its executor and its outcome on an Arc change"
            ),
            topic!(
                "lineage",
                "The marker that names a launching session, and launch evidence"
            ),
            topic!("hosted", "Runs on a provider's hosted sessions"),
            topic!(
                "cos",
                "Chat On Steroids preflight, single-shot ask, and optional broker workers"
            ),
        ],
    },
];

fn topics() -> impl Iterator<Item = &'static Topic> {
    GROUPS.iter().flat_map(|group| group.topics.iter())
}

/// Every topic name, for the argument parser to accept and to list.
pub fn topic_names() -> Vec<&'static str> {
    topics().map(|topic| topic.name).collect()
}

fn index() -> String {
    let mut out =
        String::from("Guide topics, one at a time with `agent-delegate guide <topic>`:\n");
    for group in GROUPS {
        out.push_str(&format!("\n{}\n", group.title));
        for topic in group.topics {
            out.push_str(&format!(
                "  agent-delegate guide {:<11} {}\n",
                topic.name, topic.summary
            ));
        }
    }
    out.push_str(
        "\n  agent-delegate guide --search TEXT    The topics and command helps that mention TEXT.\n  \
         agent-delegate guide --all            Every topic at once: long, only when asked for.\n  \
         agent-delegate <command> --help       A command's full contract.\n",
    );
    out
}

/// Every topic, each exactly as it prints alone.
fn all() -> String {
    topics()
        .map(|topic| topic.body)
        .collect::<Vec<_>>()
        .join("\n")
}

/// A place the guide's text lives, and the command that prints it.
struct Route {
    command: String,
    text: String,
}

/// The map, every topic, and every visible command's rendered `--help`.
fn routes(root: &Command) -> Vec<Route> {
    let mut routes = vec![Route {
        command: "agent-delegate".to_owned(),
        text: MAP.to_owned(),
    }];
    routes.extend(topics().map(|topic| Route {
        command: format!("agent-delegate guide {}", topic.name),
        text: topic.body.to_owned(),
    }));
    let mut root = root.clone();
    root.build();
    help_routes(&root, "agent-delegate", &mut routes);
    routes
}

fn help_routes(command: &Command, path: &str, routes: &mut Vec<Route>) {
    for sub in command.get_subcommands() {
        if sub.get_name() == "help" || sub.is_hide_set() {
            continue;
        }
        let path = format!("{path} {}", sub.get_name());
        routes.push(Route {
            command: format!("{path} --help"),
            text: sub.clone().render_long_help().to_string(),
        });
        help_routes(sub, &path, routes);
    }
}

/// List each route whose text holds `needle`, with its first matching lines.
/// The match is literal and ignores case. No route's whole text is returned.
fn search(root: &Command, needle: &str) -> Result<String> {
    anyhow::ensure!(!needle.trim().is_empty(), "--search needs text to look for");
    let wanted = needle.to_lowercase();
    let mut out = String::new();
    for route in routes(root) {
        let matching: Vec<&str> = route
            .text
            .lines()
            .filter(|line| line.to_lowercase().contains(&wanted))
            .collect();
        if matching.is_empty() {
            continue;
        }
        out.push_str(&format!("{}\n", route.command));
        for line in matching.iter().take(SEARCH_CONTEXT_LINES) {
            out.push_str(&format!("    {}\n", excerpt(line.trim(), &wanted)));
        }
        if matching.len() > SEARCH_CONTEXT_LINES {
            out.push_str(&format!(
                "    … {} more matching lines\n",
                matching.len() - SEARCH_CONTEXT_LINES
            ));
        }
    }
    if out.is_empty() {
        out = format!(
            "No guide topic or command help mentions `{needle}`. `agent-delegate guide` lists the topics.\n"
        );
    }
    Ok(out)
}

/// One line of search context. A long line is cut to a window around the
/// match, on character boundaries, with an ellipsis at each cut end.
fn excerpt(line: &str, wanted: &str) -> String {
    const WIDTH: usize = 160;
    let characters: Vec<char> = line.chars().collect();
    if characters.len() <= WIDTH {
        return line.to_owned();
    }
    let lowered = line.to_lowercase();
    let at = lowered
        .find(wanted)
        .map_or(0, |byte| lowered[..byte].chars().count());
    let start = at.saturating_sub(WIDTH / 4).min(characters.len() - WIDTH);
    let window: String = characters[start..start + WIDTH].iter().collect();
    let before = if start > 0 { "…" } else { "" };
    let after = if start + WIDTH < characters.len() {
        "…"
    } else {
        ""
    };
    format!("{before}{window}{after}")
}

/// What `agent-delegate guide` prints: the index, one topic, a search, or
/// every topic. `root` is the whole command tree, for searching command help.
pub fn answer(
    root: &Command,
    topic: Option<&str>,
    everything: bool,
    needle: Option<&str>,
) -> Result<String> {
    if let Some(needle) = needle {
        return search(root, needle);
    }
    if everything {
        return Ok(all());
    }
    Ok(match topic {
        None => index(),
        Some(name) => topics()
            .find(|topic| topic.name == name)
            .map(|topic| topic.body.to_owned())
            .ok_or_else(|| {
                anyhow::anyhow!("no guide topic `{name}`; `agent-delegate guide` lists them")
            })?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// The most lines the map may hold.
    const MAP_MAX_LINES: usize = 80;
    /// The most bytes the map may hold.
    const MAP_MAX_BYTES: usize = 6_144;
    /// The most bytes one topic may hold. A topic that outgrows it is split.
    const TOPIC_MAX_BYTES: usize = 16_384;

    /// A reader who prints the map gets all of it in one modest read. Rejects
    /// a map that grows until readers cut it short and lose its end.
    #[test]
    fn the_map_fits_one_reading() {
        assert!(
            MAP.lines().count() <= MAP_MAX_LINES,
            "{} lines",
            MAP.lines().count()
        );
        assert!(MAP.len() <= MAP_MAX_BYTES, "{} bytes", MAP.len());
    }

    /// One topic is one bounded read. Rejects a topic that has grown into a
    /// manual of its own instead of being split.
    #[test]
    fn every_topic_fits_its_bound() {
        for topic in topics() {
            assert!(
                topic.body.len() <= TOPIC_MAX_BYTES,
                "`{}` holds {} bytes; split it",
                topic.name,
                topic.body.len()
            );
            assert!(
                topic.body.ends_with('\n'),
                "`{}` must end with a newline",
                topic.name
            );
        }
    }

    /// The map routes to every topic and to nothing else. Rejects a topic no
    /// reader of the map can discover, and a route that names no topic.
    #[test]
    fn the_map_names_every_topic_and_only_topics() {
        let known: BTreeSet<&str> = topics().map(|topic| topic.name).collect();
        assert_eq!(known.len(), topics().count(), "a topic name repeats");
        let named: BTreeSet<&str> = MAP
            .lines()
            .filter_map(|line| line.trim().strip_prefix("Topics:"))
            .flat_map(str::split_whitespace)
            .collect();
        assert_eq!(named, known);
    }

    /// A topic that sends its reader to another topic names one that exists.
    /// Rejects a cross-reference left pointing at a renamed or removed topic.
    #[test]
    fn every_cross_reference_names_a_topic() {
        let known: BTreeSet<&str> = topics().map(|topic| topic.name).collect();
        for topic in topics() {
            for (at, _) in topic.body.match_indices("`agent-delegate guide ") {
                let rest = &topic.body[at + "`agent-delegate guide ".len()..];
                let name = &rest[..rest.find('`').expect("a closed reference")];
                assert!(known.contains(name), "`{}` refers to `{name}`", topic.name);
            }
        }
    }
}

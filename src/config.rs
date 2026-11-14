//! `${XDG_CONFIG_HOME:-$HOME/.config}/agent-delegate/config.json`: optional
//! operator defaults. Unknown keys refuse, so a misspelled key never passes
//! for an absent one. A process reads the file once, so every decision one
//! command makes, its route and its memory admission, sees the same file.

use anyhow::{Context, Result};
use serde::Deserialize;
use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    #[serde(default)]
    pub memory_max: Option<String>,
    #[serde(default)]
    pub memory_total: Option<String>,
    /// The shared slice's MemoryHigh: a size, or a percentage of the total.
    #[serde(default)]
    pub memory_high: Option<String>,
    /// The host MemAvailable below which a run is refused.
    #[serde(default)]
    pub memory_host_reserve: Option<String>,
    /// What admission keeps free inside the pool, below the budget.
    #[serde(default)]
    pub memory_reserve: Option<String>,
    /// The pool's `memory.pressure` `full avg10`, in percent, at or above
    /// which admission refuses new runs.
    #[serde(default)]
    pub memory_pressure_full: Option<String>,
    /// The provider adapter a hosted run invokes. It must be absolute.
    #[serde(default)]
    pub hosted_adapter: Option<PathBuf>,
    /// How commands consult agent-routing: `auto`, `required` or `off`.
    /// A command's `--routing` takes precedence.
    #[serde(default)]
    pub routing: Option<crate::route::RoutingSetting>,
}

pub(crate) fn path() -> Result<PathBuf> {
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .context("HOME is not set")?;
    Ok(config_home.join("agent-delegate/config.json"))
}

/// The configuration file's contents, or the defaults when it is absent,
/// as this process first read them.
pub(crate) fn load() -> Result<Config> {
    static LOADED: OnceLock<std::result::Result<Config, String>> = OnceLock::new();
    LOADED
        .get_or_init(|| read().map_err(|error| format!("{error:#}")))
        .clone()
        .map_err(anyhow::Error::msg)
}

fn read() -> Result<Config> {
    let path = path()?;
    match fs::read(&path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

//! Optional bridge to Chat On Steroids's local worker broker.
//!
//! The browser broker, not this crate, owns worker sessions and delivery.
//! Its CLI is kept as a separate executable so the ordinary backend run
//! store never mistakes a sent message for a completed coding-agent process.

use anyhow::{bail, Context, Result};
use serde_json::Value;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MODEL_FRESHNESS: Duration = Duration::from_secs(72 * 60 * 60);
const REQUIRED_EFFORT: &str = "xhigh";

fn bridge_available() -> bool {
    env::var_os("PATH").is_some_and(|paths| {
        env::split_paths(&paths).any(|dir| {
            let candidate = dir.join("cos-bridge");
            fs::metadata(candidate).is_ok_and(|metadata| {
                use std::os::unix::fs::PermissionsExt;
                metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
            })
        })
    })
}

fn user_data_dir(explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(directory) = explicit {
        return Ok(directory.to_path_buf());
    }
    let config_home = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")));
    Ok(config_home
        .context(
            "CoS user-data directory is unknown: set HOME or XDG_CONFIG_HOME, or pass --data-dir",
        )?
        .join("chat-on-steroids"))
}

fn read_json(path: &Path) -> Result<Value> {
    let bytes = fs::read(path)
        .with_context(|| format!("cannot read CoS settings at {}", path.display()))?;
    serde_json::from_slice(&bytes)
        .with_context(|| format!("invalid CoS JSON at {}", path.display()))
}

/// The native picker returns models in its own preference order, without
/// release dates. The first non-Pro xhigh entry is the current best observed
/// proxy for a newest general ChatGPT model, not a claim of chronological proof.
fn first_non_pro_xhigh(catalog: &Value) -> Option<(&str, &str)> {
    let models = catalog.get("models")?.as_array()?;
    models.iter().find_map(|model| {
        let id = model.get("id")?.as_str()?;
        let label = model.get("label")?.as_str()?;
        let offered = model.get("efforts")?.as_array()?;
        let is_pro = [id, label].iter().any(|name| {
            name.split(|part: char| !part.is_ascii_alphanumeric())
                .any(|word| word.eq_ignore_ascii_case("pro"))
        });
        (offered
            .iter()
            .any(|effort| effort.as_str() == Some(REQUIRED_EFFORT))
            && !is_pro)
            .then_some((id, label))
    })
}

/// A broker spawn cannot override its model or reasoning. Require the app's
/// worker defaults to match a recently observed picker choice before sending
/// any task, rather than silently launching at an unknown or Pro tier.
fn check_worker_model_policy(directory: &Path, now_ms: u64) -> Result<()> {
    let catalog = read_json(&directory.join("state/chat-models.json"))
        .context("refresh Available ChatGPT models in CoS Settings → Agents & automation")?;
    let observed_at = catalog
        .get("observedAt")
        .and_then(Value::as_u64)
        .context("CoS has no timestamped model observation; refresh Available ChatGPT models")?;
    if now_ms < observed_at || now_ms - observed_at > MODEL_FRESHNESS.as_millis() as u64 {
        bail!("CoS's model observation is older than 72 hours or has a future timestamp; refresh Available ChatGPT models before delegating");
    }
    let (expected_id, expected_label) = first_non_pro_xhigh(&catalog)
        .context("the observed ChatGPT picker has no non-Pro model offering xhigh; refresh models or use another delegation backend")?;

    let settings = read_json(&directory.join("config.json"))?;
    let worker = settings
        .get("multiAgent")
        .context("CoS multi-agent settings are unavailable")?;
    let selected = worker
        .get("defaultModel")
        .and_then(Value::as_str)
        .unwrap_or("");
    let effort = worker
        .get("defaultReasoning")
        .and_then(Value::as_str)
        .unwrap_or("");
    if selected != expected_id || effort != REQUIRED_EFFORT {
        bail!(
            "CoS worker defaults do not meet the latest non-Pro xhigh policy. The current model picker prefers {expected_label} ({expected_id}) at xhigh; CoS worker model is {} and reasoning is {}. In CoS Settings → Agents & automation, select that observed worker model and Extra high reasoning, then retry. No worker was created. The local worker API cannot choose a model per task.",
            if selected.is_empty() { "Automatic" } else { selected },
            if effort.is_empty() { "Automatic" } else { effort }
        );
    }
    Ok(())
}

/// Preserve cos-bridge's JSON-line output, error codes and at-most-once
/// delivery behavior. A missing executable is never installed or substituted.
pub fn forward(action: &str, request_file: Option<&Path>, data_dir: Option<&Path>) -> Result<i32> {
    if !bridge_available() {
        bail!("cos-bridge is not installed or executable on PATH. Install it explicitly from https://github.com/abdulsalamgs/cos-bridge; agent-delegate never installs dependencies automatically");
    }
    if action == "delegate" {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system time is before the Unix epoch")?
            .as_millis() as u64;
        check_worker_model_policy(&user_data_dir(data_dir)?, now_ms)?;
    }
    let mut command = Command::new("cos-bridge");
    command.arg(action).stdin(Stdio::null());
    if let Some(path) = request_file {
        command.arg("--request-file").arg(path);
    }
    if let Some(path) = data_dir {
        command.arg("--data-dir").arg(path);
    }
    let status = command.status().context("cannot execute cos-bridge")?;
    Ok(status.code().unwrap_or(126))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selects_first_non_pro_xhigh_model_in_observed_order() {
        let catalog = serde_json::json!({"models": [
            {"id":"future-pro","label":"Future Pro","efforts":["pro","xhigh"]},
            {"id":"future","label":"Future","efforts":["high","xhigh"]},
            {"id":"old","label":"Old","efforts":["xhigh"]}
        ]});
        assert_eq!(first_non_pro_xhigh(&catalog), Some(("future", "Future")));
    }
}

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};

use agent_delegate::backend_contracts;

#[derive(Debug, Parser)]
#[command(
    name = "agent-delegate",
    version,
    about = "Run bounded tasks through coding-agent CLI backends"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Start a bounded task.
    Run,
    /// Continue a retained task.
    Resume,
    /// Branch a retained task.
    Fork,
    /// Show delegated-task liveness.
    Status,
    /// Wait for a delegated task.
    Wait,
    /// List delegated tasks.
    List,
    /// Show a delegated-task log.
    Log,
    /// Show the invocation contract for every backend.
    Backends,
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Backends => {
            print!("{}", backend_contracts());
            Ok(())
        }
        Command::Run => not_implemented("run"),
        Command::Resume => not_implemented("resume"),
        Command::Fork => not_implemented("fork"),
        Command::Status => not_implemented("status"),
        Command::Wait => not_implemented("wait"),
        Command::List => not_implemented("list"),
        Command::Log => not_implemented("log"),
    }
}

fn not_implemented(command: &str) -> Result<()> {
    bail!("{command} is not implemented yet")
}

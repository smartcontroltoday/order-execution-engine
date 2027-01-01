//! Demo and fault-case runner.

mod demo;

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use fault_harness::{Case, CaseReport, run_case};

#[derive(Debug, Parser)]
#[command(version, about = "Order execution engine on a simulated venue. No real orders.")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Shows timeouts, races, a crash and the risk checks, then runs 200 random cases.
    Demo,
    /// Repeats one random case.
    Replay {
        /// Seed of the case.
        #[arg(long)]
        seed: u64,
        /// Number of random actions.
        #[arg(long, default_value_t = 30)]
        actions: u32,
        /// Prints every observed order state.
        #[arg(long)]
        trace: bool,
        /// Prints the engine's log to stderr.
        #[arg(long)]
        log: bool,
    },
    /// Runs many random cases and stops at the first failure.
    Fuzz {
        /// Number of cases.
        #[arg(long, default_value_t = 200)]
        cases: u64,
        /// First seed; the following cases use the next numbers.
        #[arg(long, default_value_t = 0)]
        first_seed: u64,
        /// Number of random actions per case.
        #[arg(long, default_value_t = 30)]
        actions: u32,
    },
}

fn summary(r: &CaseReport) -> String {
    format!(
        "{} orders, {} fills, {} orders were Unknown at some point, {} resends, {} crashes",
        r.orders, r.fills, r.unknown, r.resends, r.crashes
    )
}

fn fuzz(cases: u64, first_seed: u64, actions: u32) -> Result<String, String> {
    let mut total = CaseReport::default();
    for seed in first_seed..first_seed.saturating_add(cases) {
        let report = run_case(Case { seed, actions }).map_err(|e| format!("FAILED: {e}"))?;
        total.orders += report.orders;
        total.fills += report.fills;
        total.unknown += report.unknown;
        total.resends += report.resends;
        total.crashes += report.crashes;
    }
    Ok(format!("{cases} cases passed: {}", summary(&total)))
}

fn replay(case: Case, trace: bool) -> Result<String, String> {
    let report = run_case(case).map_err(|e| format!("FAILED: {e}"))?;
    if trace {
        for line in &report.trace {
            println!("{line}");
        }
    }
    Ok(format!("seed {} passed: {}", case.seed, summary(&report)))
}

fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Demo => {
            demo::run().map_err(|e| format!("demo failed: {e}")).and_then(|()| fuzz(200, 0, 30))
        }
        Command::Replay { seed, actions, trace, log } => {
            if log {
                tracing_subscriber::fmt()
                    .with_max_level(tracing_subscriber::filter::LevelFilter::DEBUG)
                    .with_writer(std::io::stderr)
                    .without_time()
                    .with_ansi(false)
                    .init();
            }
            replay(Case { seed, actions }, trace)
        }
        Command::Fuzz { cases, first_seed, actions } => fuzz(cases, first_seed, actions),
    };
    match result {
        Ok(text) => {
            println!("{text}");
            ExitCode::SUCCESS
        }
        Err(text) => {
            eprintln!("{text}");
            ExitCode::FAILURE
        }
    }
}

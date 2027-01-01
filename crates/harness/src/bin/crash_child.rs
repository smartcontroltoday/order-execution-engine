//! A trading process for the SIGKILL tests: `crash_child JOURNAL ADDRESS [before|after STEP]`.
//!
//! At the given journal write it prints `CRASHPOINT` and freezes completely, so that the
//! parent can kill it exactly there. Without a crash point it prints `DONE` at the end.

use std::{env, io::Write, process::ExitCode};

use fault_harness::{CrashPoint, CrashingJournal, SetupError, When, fast_config, run_script};
use order_engine::{Clock, IdGenerator, SqliteJournal};
use venue_simulator::remote::RemoteGateway;

fn freeze() {
    println!("CRASHPOINT");
    let _ = std::io::stdout().flush();
    // The runtime has one thread, so nothing else in this process runs any more.
    loop {
        std::thread::park();
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => {
            println!("DONE");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("crash_child: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), SetupError> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (path, address, point) = match args.as_slice() {
        [path, address] => (path, address, None),
        [path, address, when, step] => {
            let when = if when == "before" { When::Before } else { When::After };
            (path, address, Some(CrashPoint { step: step.parse()?, when }))
        }
        _ => return Err("usage: crash_child JOURNAL ADDRESS [before|after STEP]".into()),
    };
    let journal = CrashingJournal::new(SqliteJournal::open(path).await?, point, freeze);
    let gateway = RemoteGateway::new(address.parse()?);
    run_script(fast_config()?, gateway, journal, Clock::System, IdGenerator::random("t")?).await
}

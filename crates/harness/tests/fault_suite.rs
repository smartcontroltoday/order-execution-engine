//! Random sequences of actions, network faults and crashes.
//!
//! Every failure message contains the seed and a command that repeats the run.
//! `FAULT_CASES` sets the number of cases, for example for a nightly run.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{DateTime, Utc};
use execution_gateway::{
    CancelError, ClientOrderId, EventStream, ExchangeGateway, Fill, NewOrder, OrderReport,
    PlaceError, QueryError, QueryOutcome, SubscribeError,
};
use fault_harness::{Case, CaseReport, run_case, run_case_with};
use proptest::{prelude::*, test_runner::Config};
use venue_simulator::SimVenue;

fn config() -> Config {
    let cases = std::env::var("FAULT_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(200);
    // The printed command identifies a failure; a regression file would only repeat it.
    Config { cases, failure_persistence: None, ..Config::default() }
}

proptest! {
    #![proptest_config(config())]

    /// Filled quantity never exceeds the order quantity, the position equals the signed sum of the
    /// unique fills, no request is executed twice, and the end state equals the venue's books.
    /// Proptest shrinks the number of actions of a failing seed.
    #[test]
    fn random_faults_never_break_the_invariants(seed in any::<u64>(), actions in 1u32..60) {
        if let Err(failure) = run_case(Case { seed, actions }) {
            return Err(TestCaseError::fail(failure.to_string()));
        }
    }
}

#[test]
fn fixed_seeds_cover_the_interesting_paths() {
    let mut total = CaseReport::default();
    for seed in 0..100 {
        let report = run_case(Case { seed, actions: 30 }).unwrap_or_else(|e| panic!("{e}"));
        total.fills += report.fills;
        total.unknown += report.unknown;
        total.resends += report.resends;
        total.crashes += report.crashes;
    }
    // Guards against a harness that silently stops testing anything.
    assert!(total.fills > 500, "{} fills", total.fills);
    assert!(total.unknown > 50, "{} unknown orders", total.unknown);
    assert!(total.resends > 10, "{} resends", total.resends);
    assert!(total.crashes > 50, "{} crashes", total.crashes);
}

#[test]
fn a_seed_reproduces_the_run_exactly() {
    let mut different = 0;
    for seed in 0..20 {
        let case = Case { seed, actions: 40 };
        let first = run_case(case).unwrap_or_else(|e| panic!("{e}"));
        let second = run_case(case).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(first, second, "seed {seed} gave two different runs");
        let other = run_case(Case { seed: seed + 1_000, actions: 40 });
        different += usize::from(other.unwrap_or_else(|e| panic!("{e}")).trace != first.trace);
    }
    assert_eq!(different, 20);
}

/// Breaks the contract in the most tempting way: a timeout is reported as "not sent".
struct Liar(SimVenue);

impl ExchangeGateway for Liar {
    async fn place(&self, order: NewOrder) -> Result<OrderReport, PlaceError> {
        self.0.place(order).await.map_err(|e| match e {
            PlaceError::OutcomeUnknown { reason } => PlaceError::NotSent { reason },
            other => other,
        })
    }
    async fn cancel(&self, id: &ClientOrderId) -> Result<OrderReport, CancelError> {
        self.0.cancel(id).await
    }
    async fn query(&self, id: &ClientOrderId) -> Result<QueryOutcome, QueryError> {
        self.0.query(id).await
    }
    async fn open_orders(&self) -> Result<Vec<OrderReport>, QueryError> {
        self.0.open_orders().await
    }
    async fn trades_since(&self, since: DateTime<Utc>) -> Result<Vec<Fill>, QueryError> {
        self.0.trades_since(since).await
    }
    async fn subscribe(&self) -> Result<EventStream, SubscribeError> {
        self.0.subscribe().await
    }
}

/// The suite must be able to fail, and its message must lead back to the same failure.
#[test]
fn a_contract_violation_is_caught_and_reproducible() {
    let failure = (0..200)
        .find_map(|seed| run_case_with(Case { seed, actions: 30 }, Liar).err())
        .expect("200 cases did not notice a gateway that lies");
    let again = run_case_with(failure.case, Liar).expect_err("the failure is not reproducible");
    assert_eq!(failure.to_string(), again.to_string());
    let Case { seed, actions } = failure.case;
    let command =
        format!("cargo run -p order-engine-cli -- replay --seed {seed} --actions {actions}");
    assert!(failure.to_string().contains(&command), "{failure}");
    println!("{failure}");
}

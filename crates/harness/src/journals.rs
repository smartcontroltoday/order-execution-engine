use std::{fmt, future::pending, path::Path};

use futures::executor::block_on;
use order_engine::{Journal, JournalError, JournalState, JournalTx, SqliteJournal};

/// Runs SQLite synchronously on the runtime thread.
///
/// SQLx uses a background thread. Its wake-ups arrive at random moments, and a paused Tokio clock
/// may jump ahead meanwhile. Blocking removes both effects, so a run depends on the seed only.
#[derive(Debug)]
pub struct BlockingJournal {
    inner: Option<SqliteJournal>,
}

fn closed() -> JournalError {
    JournalError::Storage("the journal is closed".into())
}

impl BlockingJournal {
    /// Opens a journal without disk syncs.
    ///
    /// # Errors
    /// If the file cannot be opened.
    pub fn open(path: &Path) -> Result<Self, JournalError> {
        Ok(Self { inner: Some(block_on(SqliteJournal::open_without_fsync(path))?) })
    }

    /// The descriptions of quarantined messages.
    ///
    /// # Errors
    /// If the file cannot be read.
    pub fn anomalies(&mut self) -> Result<Vec<String>, JournalError> {
        block_on(self.inner.as_mut().ok_or_else(closed)?.anomalies())
    }

    /// The history as `(time, order id, event)`.
    ///
    /// # Errors
    /// If the file cannot be read.
    pub fn audit_log(&mut self) -> Result<Vec<(String, Option<String>, String)>, JournalError> {
        block_on(self.inner.as_mut().ok_or_else(closed)?.audit_log())
    }
}

impl Journal for BlockingJournal {
    async fn load(&mut self) -> Result<JournalState, JournalError> {
        block_on(self.inner.as_mut().ok_or_else(closed)?.load())
    }

    async fn commit(&mut self, tx: &JournalTx) -> Result<(), JournalError> {
        block_on(self.inner.as_mut().ok_or_else(closed)?.commit(tx))
    }
}

impl Drop for BlockingJournal {
    fn drop(&mut self) {
        if let Some(journal) = self.inner.take() {
            // Release the file lock now; the next engine opens the file immediately.
            let _ = block_on(journal.close());
        }
    }
}

/// Side of a journal write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    /// The step is lost, but everything before it has happened, including network requests.
    Before,
    /// The step is durable, but nothing that should follow has happened.
    After,
}

/// A place where the engine dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrashPoint {
    /// Number of the journal write, starting with 0, counted from the start of the process.
    pub step: u64,
    /// Before or after that write.
    pub when: When,
}

/// Calls a function at a crash point and then never continues.
pub struct CrashingJournal<J> {
    inner: J,
    point: Option<CrashPoint>,
    steps: u64,
    crash: Box<dyn FnMut() + Send>,
}

impl<J: fmt::Debug> fmt::Debug for CrashingJournal<J> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CrashingJournal")
            .field("inner", &self.inner)
            .field("point", &self.point)
            .field("steps", &self.steps)
            .finish_non_exhaustive()
    }
}

impl<J> CrashingJournal<J> {
    /// `crash` must make sure that the engine is dropped or the process dies.
    pub fn new(inner: J, point: Option<CrashPoint>, crash: impl FnMut() + Send + 'static) -> Self {
        Self { inner, point, steps: 0, crash: Box::new(crash) }
    }

    async fn maybe_crash(&mut self, when: When) {
        if self.point == Some(CrashPoint { step: self.steps, when }) {
            (self.crash)();
            pending::<()>().await;
        }
    }
}

impl<J: Journal> Journal for CrashingJournal<J> {
    async fn load(&mut self) -> Result<JournalState, JournalError> {
        self.inner.load().await
    }

    async fn commit(&mut self, tx: &JournalTx) -> Result<(), JournalError> {
        self.maybe_crash(When::Before).await;
        self.inner.commit(tx).await?;
        self.maybe_crash(When::After).await;
        self.steps += 1;
        Ok(())
    }
}

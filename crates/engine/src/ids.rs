use execution_gateway::{ClientOrderId, InvalidId};

use crate::config::ConfigError;

/// Generates client order ids of the form `{prefix}-{nonce}-{sequence}`.
///
/// The nonce is new for every process start, so an id is not repeated even if the
/// journal was deleted or restored from an old backup. The journal's primary
/// key is the second line of defence.
#[derive(Debug, Clone)]
pub struct IdGenerator {
    prefix: String,
    nonce: u64,
    sequence: u64,
}

const NONCE_BITS: u64 = 0xffff_ffff_ffff;

impl IdGenerator {
    /// Creates a generator with a random nonce from the operating system.
    ///
    /// # Errors
    /// If the prefix is invalid or the system has no randomness.
    pub fn random(prefix: &str) -> Result<Self, ConfigError> {
        let nonce = getrandom::u64().map_err(|e| ConfigError(format!("no randomness: {e}")))?;
        Self::with_nonce(prefix, nonce)
    }

    /// Creates a generator with a fixed nonce, for reproducible tests. Production code
    /// must use [`IdGenerator::random`].
    ///
    /// # Errors
    /// If the prefix is not 1 to 8 ASCII letters or digits.
    pub fn with_nonce(prefix: &str, nonce: u64) -> Result<Self, ConfigError> {
        let valid =
            (1..=8).contains(&prefix.len()) && prefix.bytes().all(|b| b.is_ascii_alphanumeric());
        if !valid {
            return Err(ConfigError(format!(
                "id prefix {prefix:?} must be 1 to 8 ASCII letters or digits"
            )));
        }
        Ok(Self { prefix: prefix.to_owned(), nonce: nonce & NONCE_BITS, sequence: 0 })
    }

    pub(crate) fn next_id(&mut self) -> Result<ClientOrderId, InvalidId> {
        self.sequence += 1;
        // At most 8 + 1 + 12 + 1 + 14 = 36 characters for any realistic sequence.
        ClientOrderId::new(format!("{}-{:012x}-{}", self.prefix, self.nonce, self.sequence))
    }

    /// Whether an id was created by an engine with this prefix.
    pub(crate) fn is_own(&self, id: &ClientOrderId) -> bool {
        id.as_str().strip_prefix(self.prefix.as_str()).is_some_and(|rest| rest.starts_with('-'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_unique_and_recognisable() {
        let mut first = IdGenerator::with_nonce("oe", 1).unwrap();
        let mut second = IdGenerator::with_nonce("oe", 2).unwrap();
        let ids: std::collections::BTreeSet<_> =
            (0..100).flat_map(|_| [first.next_id().unwrap(), second.next_id().unwrap()]).collect();
        assert_eq!(ids.len(), 200);
        assert!(ids.iter().all(|id| first.is_own(id) && id.as_str().len() <= 36));
        assert!(!first.is_own(&ClientOrderId::new("oex-1-1").unwrap()));
    }

    #[test]
    fn random_nonces_differ_between_starts() {
        let mut a = IdGenerator::random("oe").unwrap();
        let mut b = IdGenerator::random("oe").unwrap();
        assert_ne!(a.next_id().unwrap(), b.next_id().unwrap());
    }

    #[test]
    fn prefix_is_validated() {
        assert!(IdGenerator::with_nonce("", 1).is_err());
        assert!(IdGenerator::with_nonce("a-b", 1).is_err());
        assert!(IdGenerator::with_nonce("ninechars", 1).is_err());
    }
}

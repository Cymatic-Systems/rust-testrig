//! Random identifiers for slices of a shared component.

use std::collections::hash_map::RandomState;
use std::fmt::{self, Display};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static COUNTER: AtomicU64 = AtomicU64::new(0);

const BASE36: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";

/// Process-unique-ish random number from std only (no rand dependency).
pub(crate) fn random_u64() -> u64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u32(std::process::id());
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    hasher.write_u128(nanos);
    hasher.finish()
}

/// Identifier of one slice: 12 chars, first `a-z`, rest `a-z0-9`.
///
/// Safe to use as a database or topic name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SliceId(String);

impl SliceId {
    /// Generate a fresh random id.
    #[must_use]
    pub fn random() -> Self {
        // one u64 has too little entropy for 12 chars (letter + 11 base36
        // digits), so use two: first gives the letter + 5 digits, second 6.
        let mut first = random_u64();
        let mut second = random_u64();
        let mut id = String::with_capacity(12);
        id.push(char::from(b'a' + (first % 26) as u8));
        first /= 26;
        for _ in 0..5 {
            id.push(char::from(BASE36[(first % 36) as usize]));
            first /= 36;
        }
        for _ in 0..6 {
            id.push(char::from(BASE36[(second % 36) as usize]));
            second /= 36;
        }
        Self(id)
    }

    /// The id as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for SliceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SliceId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

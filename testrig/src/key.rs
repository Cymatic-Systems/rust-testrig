//! Stable identity of a component configuration.

use std::fmt::{self, Display};

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Identity of a component configuration: a kind plus a hash of its fields.
///
/// The hash is FNV-1a 64 computed here, so it is stable across processes and
/// crate versions. Field order matters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ComponentKey {
    kind: &'static str,
    hash: u64,
}

fn mix(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

fn mix_prefixed(hash: u64, bytes: &[u8]) -> u64 {
    let hash = mix(hash, &(bytes.len() as u64).to_le_bytes());
    mix(hash, bytes)
}

impl ComponentKey {
    /// Start a key for `kind`, which must only contain `[a-z0-9-]`.
    #[must_use]
    pub fn new(kind: &'static str) -> Self {
        debug_assert!(
            !kind.is_empty()
                && kind
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "component kind must be [a-z0-9-]: {kind:?}"
        );
        let hash = mix(FNV_OFFSET, b"testrig-key-v1");
        let hash = mix(hash, kind.as_bytes());
        Self { kind, hash }
    }

    /// Mix a named field into the key. Both name and value are length-prefixed.
    #[must_use]
    pub fn field(mut self, name: &str, value: impl Display) -> Self {
        let rendered = value.to_string();
        self.hash = mix_prefixed(self.hash, name.as_bytes());
        self.hash = mix_prefixed(self.hash, rendered.as_bytes());
        self
    }

    /// The kind this key was created with.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        self.kind
    }
}

impl Display for ComponentKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{:016x}", self.kind, self.hash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_golden_value() {
        let key = ComponentKey::new("redis").field("image", "redis:7");
        assert_eq!(key.to_string(), "redis-c7914ca4ac8327f1");
    }
}

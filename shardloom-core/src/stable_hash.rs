// SPDX-License-Identifier: Apache-2.0
//! Incremental FNV-1a over specified bytes. Each caller owns its framing.
//! For deterministic partitioning and observations only. Never an equality
//! witness, authentication mechanism or substitute for checking a full key.

/// Fixed-width state, independent of platform, map seeds or process identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fnv1a64 {
    state: u64,
}

impl Fnv1a64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: Self::OFFSET,
        }
    }

    pub fn update(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.state ^= u64::from(*byte);
            self.state = self.state.wrapping_mul(Self::PRIME);
        }
    }

    #[must_use]
    pub const fn finish(&self) -> u64 {
        self.state
    }
}

impl Default for Fnv1a64 {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Write for Fnv1a64 {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.update(value.as_bytes());
        Ok(())
    }
}

#[must_use]
pub fn fnv1a64(input: &[u8]) -> u64 {
    let mut digest = Fnv1a64::new();
    digest.update(input);
    digest.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write;

    #[test]
    fn fnv1a64_preserves_fixed_bytes_across_chunks_and_formatted_keys() {
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"foobar"), 0x8594_4171_f739_67e8);
        let mut digest = Fnv1a64::new();
        digest.update(b"foo");
        digest.write_str("bar").unwrap();
        assert_eq!(digest.finish(), fnv1a64(b"foobar"));
        write!(&mut digest, "i{};", -125).unwrap();
        assert_eq!(digest.finish(), fnv1a64(b"foobari-125;"));
    }
}

//! Stable, non-cryptographic row partitioning over the native key encoder.

use super::{KeyColumn, Result, Value, vortex_error};
use crate::local_primitives::mix_sample_score;
use crate::resident_session::NativeExecutionContext;
use shardloom_core::stable_hash::Fnv1a64;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::local_primitives) struct Bucket {
    prefix: Fnv1a64,
    count: u64,
}

impl Bucket {
    pub(in crate::local_primitives) fn new(count: u64, seed: &str) -> Self {
        let mut prefix = Fnv1a64::new();
        prefix.update(b"shardloom.bucket.v1\0");
        prefix.update(seed.as_bytes());
        // A delimiter outside the UTF-8 alphabet unambiguously ends the seed.
        prefix.update(&[0xff]);
        Self { prefix, count }
    }

    pub(super) fn value(
        self,
        key: &KeyColumn,
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Value<'static>> {
        let mut state = self.prefix;
        key.write_group_key(row, &mut state, context.cancellation())?;
        let index = mix_sample_score(state.finish()) % self.count;
        Ok(Value::Int(i64::try_from(index).map_err(vortex_error)?))
    }
}

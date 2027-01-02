//! Read ahead only in the immutable directory. Bloom accounting, collision
//! walks, exact equality and the consumer all run at the original row.

use super::{
    CancellationToken, EMPTY, Probe, Result, RowIndex, compound_count_partial, fingerprint,
    probe_group,
};
use std::ops::Range;

pub(in super::super) struct Sealed<'a> {
    index: &'a RowIndex,
    controls: &'a [u8],
}

/// The first eight controls, with at most one matching bucket already read.
/// A position belongs to this particular borrowed index, never to a key alone.
#[derive(Clone, Copy)]
pub(super) struct Head {
    pub(super) matches: u64,
    pub(super) empty: usize,
    pub(super) position: usize,
}

impl RowIndex {
    pub(in super::super) fn independent_probes(&self) -> Option<Sealed<'_>> {
        if !self.adaptive.sealed
            || self.ordinals().is_some()
            || self.runs().is_some()
            || self.has_duplicates()
            || self.unique_rows() < 1024
        {
            return None;
        }
        Some(Sealed {
            index: self,
            controls: &self.controls.as_ref()?.values,
        })
    }
}

impl Sealed<'_> {
    fn start(&self, hash: u64) -> Head {
        #[cfg(feature = "native-plan-observation")]
        crate::native_physical_observation::record_probe(|p| {
            p.pipeline_heads = p.pipeline_heads.saturating_add(1);
        });
        let capacity = self.index.buckets.len();
        let bucket = compound_count_partial::bucket(hash, capacity);
        let (matches, empty) = probe_group(self.controls, bucket, fingerprint(hash));
        let position = if matches == 0 {
            EMPTY
        } else {
            let lane = matches.trailing_zeros() as usize / 8;
            self.index
                .buckets
                .position((bucket + lane) & (capacity - 1))
        };
        Head {
            matches,
            empty,
            position,
        }
    }

    fn resolve(
        &self,
        hash: u64,
        head: Head,
        cancellation: &CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Option<usize>> {
        if !self.index.adaptive.might_contain(hash)? {
            #[cfg(feature = "native-plan-observation")]
            crate::native_physical_observation::record_probe(|p| {
                p.sealed_hash_rejections = p.sealed_hash_rejections.saturating_add(1);
            });
            return Ok(None);
        }
        #[cfg(feature = "native-plan-observation")]
        crate::native_physical_observation::record_probe(|p| {
            p.sealed_hash_lookups = p.sealed_hash_lookups.saturating_add(1);
            p.pipeline_lookups = p.pipeline_lookups.saturating_add(1);
        });
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|c| {
            c.row_index_lookups += 1;
            c.row_index_large_lookups += 1;
        });
        match self
            .index
            .find_with_controls(hash, self.controls, Some(head), cancellation, equal)?
        {
            Probe::Occupied(entry) => Ok(Some(entry)),
            Probe::Vacant(_) | Probe::Absent => Ok(None),
        }
    }

    /// Bound speculative work to an infallible hash of already validated
    /// native keys. Nothing past the end of this range is inspected.
    pub(in super::super) fn visit<const N: usize>(
        &self,
        rows: Range<usize>,
        cancellation: &CancellationToken,
        hash: impl Fn(usize) -> Option<u64>,
        mut equal: impl FnMut(usize, usize) -> Result<bool>,
        mut apply: impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        const {
            assert!(N.is_power_of_two() && N <= 32);
        }
        cancellation.check()?;
        let prepare = |row| hash(row).map(|hash| (hash, self.start(hash)));
        let mut pending = [None; N];
        let mut incoming = rows.clone();
        for slot in &mut pending {
            let Some(row) = incoming.next() else { break };
            *slot = prepare(row);
        }
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|c| {
            c.join_interleaved_rows += rows.len() as u64;
        });
        for (i, row) in rows.enumerate() {
            if row.is_multiple_of(1024) {
                cancellation.check()?;
            }
            let slot = &mut pending[i % N];
            let ready = *slot;
            *slot = incoming.next().and_then(prepare);
            let entry = match ready {
                Some((hash, head)) => {
                    self.resolve(hash, head, cancellation, |right| equal(row, right))?
                }
                None => None,
            };
            apply(row, entry)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_primitives::native_relational_index::JoinKeys;
    use shardloom_exec::live_memory::LiveMemoryPool;

    #[test]
    fn independent_heads_match_ordinary_walks_at_all_widths_and_hit_rates() {
        let pool = LiveMemoryPool::new(16 << 20).unwrap();
        let token = CancellationToken::default();
        // Identical complete hashes force the exact callback to disambiguate
        // several groups, including one wrapping to bucket zero.
        let hash = |i: usize| u64::MAX - (i / 19) as u64 * 41;
        let mut index = RowIndex::new(&pool).unwrap();
        for i in 0..2055 {
            index.insert(hash(i), i, &token, |_| Ok(false)).unwrap();
        }
        assert!(index.independent_probes().is_none());
        index.seal_join(JoinKeys::Rows(None), &token).unwrap();
        let ready = index.independent_probes().unwrap();
        let peak = pool.snapshot().reserved_bytes;
        for rate in [0, 5, 50, 100] {
            for len in [0, 1, 7, 8, 16, 31, 32, 33, 1031] {
                let rows = 11..11 + len;
                let key = |i: usize| {
                    if i % 100 < rate {
                        i * 113 % 2055
                    } else {
                        i + 2055
                    }
                };
                let code = |i: usize| (!i.is_multiple_of(59)).then(|| hash(key(i)));
                let mut reference = Vec::new();
                let mut expected = Vec::new();
                for i in rows.clone() {
                    let found = code(i).and_then(|h| {
                        index
                            .find_in_batch(h, &token, |r| {
                                reference.push((i, r));
                                Ok(key(i) == r)
                            })
                            .unwrap()
                    });
                    expected.push((i, found));
                }
                let evaluate = |width: usize| {
                    let mut comparisons = Vec::new();
                    let mut observed = Vec::new();
                    let check = |i, r| {
                        comparisons.push((i, r));
                        Ok(key(i) == r)
                    };
                    let accept = |i, v| {
                        observed.push((i, v));
                        Ok(())
                    };
                    match width {
                        8 => ready.visit::<8>(rows.clone(), &token, code, check, accept),
                        16 => ready.visit::<16>(rows.clone(), &token, code, check, accept),
                        32 => ready.visit::<32>(rows.clone(), &token, code, check, accept),
                        _ => unreachable!(),
                    }
                    .unwrap();
                    assert_eq!(comparisons, reference);
                    assert_eq!(observed, expected);
                    assert_eq!(pool.snapshot().reserved_bytes, peak);
                };
                for width in [8, 16, 32] {
                    evaluate(width);
                }
            }
        }
        drop(index);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn independent_heads_stop_at_first_error_and_cancel_inside_collision_walks() {
        let pool = LiveMemoryPool::new(16 << 20).unwrap();
        let token = CancellationToken::default();
        let mut index = RowIndex::new(&pool).unwrap();
        for i in 0..1500 {
            index.insert(7, i, &token, |_| Ok(false)).unwrap();
        }
        index.seal_join(JoinKeys::Rows(None), &token).unwrap();
        let ready = index.independent_probes().unwrap();
        let mut visits = 0;
        let result = ready.visit::<8>(
            0..100,
            &token,
            |_| Some(7),
            |i, r| {
                assert!(i <= 4);
                Ok(r == i)
            },
            |i, _| {
                visits += 1;
                if i == 4 {
                    return Err(super::super::failed());
                }
                Ok(())
            },
        );
        assert!(result.is_err());
        assert_eq!(visits, 5);

        let mut calls = 0;
        let interrupted = ready.visit::<32>(
            0..70,
            &token,
            |_| Some(7),
            |i, _| {
                assert_eq!(i, 0);
                calls += 1;
                token.cancel();
                Ok(false)
            },
            |_, _| panic!("cancelled collision published a row"),
        );
        assert!(interrupted.is_err());
        assert_eq!(calls, 1024);
        drop(index);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

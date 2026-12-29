//! Mixed dictionaries keep exact logical groups across physical remaps.

use super::{inline_cache_tests::record, *};
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _,
    arrays::{DictArray, PrimitiveArray, VarBinArray, VarBinViewArray},
    dtype::{Nullability, PType},
};

fn names(reverse: bool, binary: bool) -> ([(String, DType); 2], [String; 2]) {
    let label = if binary {
        DType::Binary(Nullability::Nullable)
    } else {
        DType::Utf8(Nullability::Nullable)
    };
    let number = DType::Primitive(PType::I64, Nullability::Nullable);
    let mut types = [label, number];
    if reverse {
        types.reverse();
    }
    let names = ["k0".to_owned(), "k1".to_owned()];
    (
        std::array::from_fn(|i| (names[i].clone(), types[i].clone())),
        names,
    )
}

fn input(domain: ArrayRef, codes: ArrayRef, numbers: ArrayRef, reverse: bool) -> ArrayRef {
    let text = DictArray::try_new(codes, domain).unwrap().into_array();
    let mut fields = vec![text, numbers];
    if reverse {
        fields.reverse();
    }
    record(fields)
}

fn label_domain(labels: &[Option<String>], binary: bool) -> ArrayRef {
    if binary {
        VarBinArray::from(
            labels
                .iter()
                .map(|s| s.as_deref().map(str::as_bytes))
                .collect::<Vec<_>>(),
        )
        .into_array()
    } else {
        VarBinViewArray::from_iter_nullable_str(labels.iter().map(Option::as_deref)).into_array()
    }
}

fn verify_partial(
    set: &RowSet<'_>,
    batch: ArrayRef,
    expected: &[usize],
    aligned: bool,
    ctx: &NativeExecutionContext<'_>,
) -> Result<()> {
    let mut partial = RowSet::new(&set.fields, &set.names, ctx.memory())?;
    partial.intern_batch(batch, ctx, 97)?;
    let matched = set.match_partial_groups(&partial, ctx)?;
    if aligned {
        let matched = matched.expect("reordered labels and aligned numbers");
        let mut seen = std::collections::BTreeSet::new();
        let ordinals = expected.iter().copied().filter(|&group| seen.insert(group));
        assert!(matched.values.iter().copied().eq(ordinals));
        let prior = ctx.memory().snapshot();
        let pressure = ctx
            .memory()
            .reserve(prior.limit_bytes - prior.reserved_bytes - 1024)?;
        assert!(set.match_partial_groups(&partial, ctx)?.is_none());
        drop(pressure);
        assert_eq!(ctx.memory().snapshot().reserved_bytes, prior.reserved_bytes);
    } else {
        assert!(matched.is_none(), "integer coordinates moved");
    }
    Ok(())
}

#[test]
fn reordered_labels_keep_prior_ordinals_in_both_key_orders() {
    use std::collections::BTreeMap;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for reverse in [false, true] {
                for binary in [false, true] {
                    let (fields, names) = names(reverse, binary);
                    let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                    let mut first = BTreeMap::new();
                    // Duplicate bytes, empty strings, null labels and null codes.
                    // Epoch 2 widens both axes but keeps some existing pairs.
                    for epoch in [0, 1, 2, 0] {
                        let mut labels = (0..257)
                            .map(|n| Some(format!("λ\0long label {n}")))
                            .collect::<Vec<_>>();
                        labels[0] = None;
                        labels[1] = Some(String::new());
                        labels[2] = labels[3].clone();
                        if epoch != 0 {
                            labels.reverse();
                        }
                        if epoch == 2 {
                            labels[3] = Some("novel".to_owned());
                            labels[4] = None;
                            labels[256] = Some("visible".to_owned());
                        }
                        let code =
                            |i: usize| (i % 258 != 257).then(|| u16::try_from(i % 258).unwrap());
                        let number = |i: usize| {
                            let n = i / 258 % 5;
                            (n != 4).then(|| i64::try_from(n).unwrap() - 3 + i64::from(epoch == 2))
                        };
                        let rows = 258 * 5 * 3;
                        let expected = (0..rows)
                            .map(|i| {
                                let key = (
                                    code(i).and_then(|c| labels[usize::from(c)].clone()),
                                    number(i),
                                );
                                let next = first.len();
                                *first.entry(key).or_insert(next)
                            })
                            .collect::<Vec<_>>();
                        let domain = label_domain(&labels, binary);
                        let codes = if epoch == 1 {
                            PrimitiveArray::from_option_iter(
                                (0..rows).map(|i| code(i).map(u64::from)),
                            )
                            .into_array()
                        } else {
                            PrimitiveArray::from_option_iter((0..rows).map(code)).into_array()
                        };
                        let batch = input(
                            domain,
                            codes,
                            PrimitiveArray::from_option_iter((0..rows).map(number)).into_array(),
                            reverse,
                        );
                        if epoch != 0 {
                            verify_partial(&set, batch.clone(), &expected, epoch == 1, ctx)?;
                        }
                        #[cfg(debug_assertions)]
                        let observation =
                            super::super::native_relational_observation::Session::start();
                        let mapping = set.intern_batch(batch, ctx, 113)?;
                        assert_eq!(mapping.values, expected);
                        assert_eq!(set.rows(), first.len());
                        #[cfg(debug_assertions)]
                        {
                            let work = observation.finish();
                            assert_eq!(work.mixed_directory_rows, rows as u64);
                            if epoch == 1 {
                                assert_eq!(work.mixed_directory_builds, 0);
                                // A code naming a NULL label never needs a byte lookup.
                                assert_eq!(work.mixed_label_remaps, 256);
                                assert_eq!(work.key_cache_hits, rows as u64);
                                assert_eq!(work.key_exact_lookups, 0);
                                assert_eq!(work.variable_hash_values, 0);
                            }
                        }
                    }
                    let before = ctx.memory().snapshot().reserved_bytes;
                    set.release_transient_caches();
                    assert!(ctx.memory().snapshot().reserved_bytes < before);
                    assert_eq!(set.rows(), first.len());
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

/// A row set can see different source encodings with disjoint physical
/// codebooks. Only positions proven over the same value bytes may survive.
#[test]
fn mixed_plain_and_encoded_inputs_share_ordinals_with_moving_limits() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for reverse in [true, false] {
                for binary in [true, false] {
                    let (fields, names) = names(reverse, binary);
                    let mut all = std::collections::BTreeMap::new();
                    let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                    let mut labels = (0..97)
                        .map(|i| Some(format!("repeated identity/{i}")))
                        .collect::<Vec<_>>();
                    labels[0] = Some(String::new());
                    labels[1] = None;
                    labels[2] = labels[4].clone();
                    let views = |items: Vec<Option<&str>>| {
                        if binary {
                            VarBinViewArray::from_iter_nullable_bin(
                                items.into_iter().map(|s| s.map(str::as_bytes)),
                            )
                            .into_array()
                        } else {
                            VarBinViewArray::from_iter_nullable_str(items).into_array()
                        }
                    };
                    for (epoch, minimum) in [0_i64, -2, 4, 0, i64::MIN, -2].into_iter().enumerate()
                    {
                        labels.rotate_left(9);
                        let rows = 4096;
                        let code = |i: usize| i % labels.len();
                        let number = |i: usize| {
                            let local = i / labels.len() % 7;
                            (local != 6).then(|| minimum + i64::try_from(local).unwrap())
                        };
                        let wanted = (0..rows)
                            .map(|i| {
                                let key =
                                    (labels[code(i)].as_deref().map(str::to_owned), number(i));
                                let pos = all.len();
                                *all.entry(key).or_insert(pos)
                            })
                            .collect::<Vec<_>>();
                        let mut batch = vec![
                            if epoch % 2 == 0 {
                                views((0..rows).map(|i| labels[code(i)].as_deref()).collect())
                            } else {
                                let codes = PrimitiveArray::from_iter(
                                    (0..rows).map(|i| u16::try_from(code(i)).unwrap()),
                                );
                                DictArray::try_new(
                                    codes.into_array(),
                                    views(labels.iter().map(Option::as_deref).collect()),
                                )
                                .unwrap()
                                .into_array()
                            },
                            PrimitiveArray::from_option_iter((0..rows).map(number)).into_array(),
                        ];
                        if reverse {
                            batch.reverse();
                        }
                        #[cfg(debug_assertions)]
                        let observation =
                            super::super::native_relational_observation::Session::start();
                        let mapped = set.intern_batch(record(batch), ctx, 128)?;
                        assert_eq!(mapped.values, wanted);
                        assert_eq!(set.rows(), all.len());
                        #[cfg(debug_assertions)]
                        {
                            let work = observation.finish();
                            assert_eq!(work.mixed_directory_builds, u64::from(epoch == 0));
                            if epoch == 1 {
                                assert!(work.mixed_axis_extensions > 0);
                            }
                            if epoch == 3 || epoch == 5 {
                                assert_eq!(work.key_cache_hits, rows as u64);
                                assert_eq!(work.key_exact_lookups, 0);
                            }
                        }
                    }
                    set.release_transient_caches();
                    assert!(set.epoch_domain.is_none());
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn sparse_codebooks_bind_only_referenced_labels_and_reset_positions_per_batch() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for reverse in [false, true] {
                for binary in [false, true] {
                    let (fields, names) = names(reverse, binary);
                    let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                    let mut groups = std::collections::BTreeMap::new();
                    // A selected page can carry the whole original codebook.
                    // Reuse positions after both shorter and reordered domains.
                    for (epoch, len) in [512, 31, 512, 512].into_iter().enumerate() {
                        let mut labels = (0..len)
                            .map(|i| Some(format!("unused {epoch}/{i}")))
                            .collect::<Vec<_>>();
                        let last = len - 1;
                        labels[1] = None;
                        labels[3] = Some("λ\0same".to_owned());
                        labels[4] = labels[3].clone();
                        labels[last] = Some(format!("other {}", epoch % 2));
                        if epoch % 2 != 0 {
                            labels.swap(3, last);
                        }
                        let codes = [
                            Some(u16::try_from(last).unwrap()),
                            Some(1),
                            None,
                            Some(3),
                            Some(4),
                            Some(4),
                        ];
                        let rows = if epoch == 0 { 2048 } else { 72 };
                        let code = |i: usize| codes[i % codes.len()];
                        let number = |i: usize| {
                            (!i.is_multiple_of(7)).then_some(i64::try_from(i % 3).unwrap())
                        };
                        let expected = (0..rows)
                            .map(|row| {
                                let text = code(row).and_then(|c| labels[usize::from(c)].clone());
                                let next = groups.len();
                                *groups.entry((text, number(row))).or_insert(next)
                            })
                            .collect::<Vec<_>>();
                        let batch = input(
                            label_domain(&labels, binary),
                            PrimitiveArray::from_option_iter((0..rows).map(code)).into_array(),
                            PrimitiveArray::from_option_iter((0..rows).map(number)).into_array(),
                            reverse,
                        );
                        #[cfg(debug_assertions)]
                        let observation =
                            super::super::native_relational_observation::Session::start();
                        let actual = set.intern_batch(batch, ctx, 127)?;
                        assert_eq!(actual.values, expected);
                        assert_eq!(set.rows(), groups.len());
                        #[cfg(debug_assertions)]
                        {
                            let work = observation.finish();
                            assert_eq!(work.mixed_directory_builds, u64::from(epoch == 0));
                            assert_eq!(work.mixed_directory_rows, rows as u64);
                            assert_eq!(work.mixed_label_remaps, 3);
                            assert_eq!(work.mixed_stored_labels, [2, 1, 0, 0][epoch]);
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn mixed_plain_declines_unique_samples_and_keeps_uncached_tail_exact() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let (fields, names) = names(false, false);
            let labels = (0..2048)
                .map(|n| Some(format!("unique label {n}")))
                .collect::<Vec<_>>();
            let plain = |labels: &[Option<String>]| {
                record(vec![
                    VarBinViewArray::from_iter_nullable_str(labels.iter().map(Option::as_deref))
                        .into_array(),
                    PrimitiveArray::from_option_iter(
                        (0..labels.len()).map(|i| Some(i64::try_from(i % 23).unwrap())),
                    )
                    .into_array(),
                ])
            };
            let unique = Batch::for_membership(plain(&labels), &names, ctx)?;
            let pair = mixed::Pair::bind(&unique).unwrap();
            assert!(pair.admit(None, ctx)?.is_none());
            let mut hot = labels;
            for value in &mut hot[..512] {
                *value = Some("long repeated value".to_owned());
            }
            hot[1024] = Some("a".repeat(8192));
            let mut set = RowSet::new(&fields, &names, ctx.memory())?;
            let ordinals = set.intern_batch(plain(&hot), ctx, 128)?;
            assert_eq!(set.rows(), 23 + 1536);
            assert!(matches!(set.epoch_domain, Some(Domain::Mixed(_))));
            assert_eq!(
                set.intern_batch(plain(&hot), ctx, 128)?.values,
                ordinals.values
            );
            assert_eq!(set.rows(), 23 + 1536);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn repeated(n: usize, corrupt: bool, spread: bool) -> ArrayRef {
    let values =
        VarBinViewArray::from_iter_nullable_str([Some("one"), None, Some("two")]).into_array();
    let codes = PrimitiveArray::from_option_iter((0..n).map(|i| {
        Some(if corrupt && i == n - 1 {
            u64::MAX
        } else {
            (i % 3) as u64
        })
    }))
    .into_array();
    let numbers = PrimitiveArray::from_option_iter((0..n).map(|i| {
        let x = i64::try_from(i % 131).unwrap();
        Some(if spread && i == 2 {
            i64::MAX
        } else {
            i64::MIN + x
        })
    }))
    .into_array();
    input(values, codes, numbers, false)
}

#[test]
fn mixed_distinct_checks_late_codes_and_skips_optional_state_under_pressure() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let cancel = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&cancel, |ctx| {
        let (fields, names) = names(false, false);
        let mut set = RowSet::new(&fields, &names, ctx.memory())?;
        set.insert_batch(repeated(2048, false, false), None, ctx, 57, None)?;
        assert_eq!(set.rows(), 393);
        assert!(matches!(&set.epoch_domain, Some(Domain::Mixed(_))));
        set.insert_batch(repeated(2048, false, true), None, ctx, 59, None)?;
        assert_eq!(set.rows(), 394);
        assert!(
            set.insert_batch(repeated(2048, true, false), None, ctx, 71, None)
                .is_err()
        );
        let values = Batch::for_membership(repeated(2048, false, false), &names, ctx)?;
        let pair = mixed::Pair::bind(&values).unwrap();
        let prior = ctx.memory().snapshot();
        let pressure = ctx
            .memory()
            .reserve(prior.limit_bytes - prior.reserved_bytes - 1024)?;
        assert!(pair.admit(None, ctx)?.is_none());
        drop(pressure);
        assert_eq!(ctx.memory().snapshot().reserved_bytes, prior.reserved_bytes);
        let sparse = Batch::for_membership(repeated(2048, false, true), &names, ctx)?;
        assert!(
            mixed::Pair::bind(&sparse)
                .unwrap()
                .admit(None, ctx)?
                .is_none()
        );
        cancel.cancel();
        pair.admit(None, ctx).map(|_| ())
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

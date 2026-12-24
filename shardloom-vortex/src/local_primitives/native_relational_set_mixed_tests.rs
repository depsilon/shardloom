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
                        let domain = if binary {
                            VarBinArray::from(
                                labels
                                    .iter()
                                    .map(|s| s.as_deref().map(str::as_bytes))
                                    .collect::<Vec<_>>(),
                            )
                            .into_array()
                        } else {
                            VarBinViewArray::from_iter_nullable_str(
                                labels.iter().map(Option::as_deref),
                            )
                            .into_array()
                        };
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
                                assert_eq!(work.mixed_label_remaps, 257);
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

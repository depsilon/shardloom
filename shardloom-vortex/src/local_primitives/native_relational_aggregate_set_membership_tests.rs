// SPDX-License-Identifier: Apache-2.0
//! Membership is defined by the value and side, never by the input row.

use super::*;
use crate::{
    local_primitives::native_relational_expression::Kind as Expr,
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use std::collections::BTreeSet;
use vortex::array::{
    IntoArray as _,
    arrays::{BoolArray, PrimitiveArray, StructArray},
    dtype::{DType, FieldNames, Nullability},
    validity::Validity,
};

fn plan(kind: Kind, count_null: bool) -> Arc<SetCount> {
    let filter = |name: &str| {
        Expression::new(
            DType::Bool(Nullability::Nullable),
            Expr::Column(name.into()),
        )
    };
    Arc::new(SetCount {
        key: "k".into(),
        ptype: PType::U64,
        kind,
        count_null,
        left: filter("a"),
        right: filter("b"),
    })
}

#[test]
fn words_merge_sliced_nullable_extremes_and_sparse_repetitions() {
    let session = ResidentVortexSession::new(8 << 20, 4).unwrap();
    let memory = session.memory().clone();
    let keys: Vec<_> = (0..1047_u64)
        .map(|i| match i % 13 {
            0 => None,
            1 => Some(u64::MAX),
            2 => Some(0),
            3 => Some(63),
            4 => Some(64),
            _ => Some((i % 293) << 47),
        })
        .collect();
    let a: Vec<_> = (0..keys.len())
        .map(|i| (i % 19 != 0).then_some(i % 3 != 1))
        .collect();
    let b: Vec<_> = (0..keys.len())
        .map(|i| (i % 17 != 0).then_some(i % 5 < 2))
        .collect();
    let input = StructArray::new(
        FieldNames::from(["k", "a", "b"]),
        [
            PrimitiveArray::from_option_iter(keys.iter().copied()).into_array(),
            BoolArray::from_iter(a.iter().copied()).into_array(),
            BoolArray::from_iter(b.iter().copied()).into_array(),
        ],
        keys.len(),
        Validity::NonNullable,
    )
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for count_null in [false, true] {
                let expected = |keep: &[Option<bool>]| {
                    (1..1045)
                        .filter(|&i| keep[i] == Some(true) && (count_null || keys[i].is_some()))
                        .map(|i| keys[i])
                        .collect::<Vec<_>>()
                };
                let (left, right) = (expected(&a), expected(&b));
                let all = left.len() + right.len();
                let lhs: BTreeSet<_> = left.into_iter().collect();
                let rhs: BTreeSet<_> = right.into_iter().collect();
                for (kind, count) in [
                    (Kind::UnionAll, all),
                    (Kind::UnionDistinct, lhs.union(&rhs).count()),
                    (Kind::Intersect, lhs.intersection(&rhs).count()),
                    (Kind::Except, lhs.difference(&rhs).count()),
                ] {
                    let bound = plan(kind, count_null);
                    let mut state = State::new(&bound, context.memory())?;
                    for range in [73..515, 1..73, 515..1045] {
                        let mut partial = State::new(&bound, context.memory())?;
                        partial.consume(&input.slice(range).unwrap(), context)?;
                        state.merge(&partial, context)?;
                    }
                    assert_eq!(state.count, count as u64, "{kind:?} null={count_null}");
                    if kind == Kind::UnionAll {
                        assert_eq!(state.words.values.capacity(), 0);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn late_matches_revoke_except_and_failed_growth_releases_every_lease() {
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let bound = plan(Kind::Except, true);
            let mut earlier = State::new(&bound, context.memory())?;
            let mut later = State::new(&bound, context.memory())?;
            for index in 0..8 {
                earlier.insert(
                    Word {
                        index,
                        left: u64::MAX,
                        right: 0,
                    },
                    context,
                )?;
                later.insert(
                    Word {
                        index,
                        left: 0,
                        right: 1,
                    },
                    context,
                )?;
            }
            assert_eq!(earlier.count, 512);
            assert_eq!(earlier.merge(&later, context)?, 504);
            assert_eq!(earlier.merge(&later, context)?, 504);
            let other = State::new(&plan(Kind::Except, true), context.memory())?;
            assert!(earlier.merge(&other, context).is_err());
            let usage = memory.snapshot();
            let _pressure = memory.reserve(usage.limit_bytes - usage.reserved_bytes)?;
            assert!(
                earlier
                    .insert(
                        Word {
                            index: 9,
                            left: 1,
                            right: 0
                        },
                        context
                    )
                    .is_err()
            );
            assert_eq!(earlier.count, 504);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

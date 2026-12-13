//! Retained group hashes refer to exact compact ordinals, never dictionary codes.
use super::{
    dictionary::{MAX_EPOCH_DOMAIN_COMPARE_LEN, MAX_EPOCH_DOMAIN_LEN},
    inline_cache_tests::record,
    *,
};
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _,
    arrays::{DictArray, PrimitiveArray, VarBinViewArray},
    dtype::Nullability,
};

fn words(values: &[Option<&str>]) -> ArrayRef {
    record(vec![
        VarBinViewArray::from_iter_nullable_str(values.iter().copied()).into_array(),
    ])
}

#[test]
fn partial_text_keys_reuse_index_hashes_across_retained_segments() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let fields = [("k0".into(), DType::Utf8(Nullability::Nullable))];
            let names = ["k0".into()];
            let mut target = RowSet::new(&fields, &names, context.memory())?;
            target.intern_batch(words(&[Some("old"), Some("same"), None]), context, 2)?;
            let mut source = RowSet::new(&fields, &names, context.memory())?;
            let raw = [
                Some("same"),
                Some("new"),
                None,
                Some("new"),
                Some("東京"),
                Some("old"),
                Some(""),
            ];
            let local = source.intern_batch(words(&raw), context, 2)?;
            assert_eq!(local.values, [0, 1, 2, 1, 3, 4, 5]);
            assert_eq!(source.table().batches().len(), 3);
            let mut mapping = ReservedVec::new(context.memory())?;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            for batch in source.indexed_batches()? {
                target.intern_merged_batch(batch, context, 1, Some(&mut mapping))?;
            }
            assert_eq!(mapping.values, [1, 3, 2, 4, 0, 5]);
            assert_eq!(target.rows(), 6);
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.key_merged_hash_reuses, 6);
                assert_eq!(counts.key_exact_lookups, 6);
                assert!(counts.membership_key_preparations.is_empty());
                assert_eq!(counts.variable_hash_values, 0);
                assert_eq!(counts.variable_hash_slot_bytes, 0);
            }
            drop(source);
            let repeated = target.intern_batch(words(&raw), context, 2)?;
            assert_eq!(repeated.values, [1, 3, 2, 3, 4, 0, 5]);
            assert_eq!(target.rows(), 6);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn transient_dictionary_slots_respect_headroom_and_release_their_entire_credit() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let len = MAX_EPOCH_DOMAIN_COMPARE_LEN + 1;
            let batch =
                Batch::for_membership(large_dictionary(len, false), &["k0".into()], context)?;
            let (domain, valid, _, binary) =
                batch.variable_dict_epoch().expect("dictionary retained");
            let snapshot = memory.snapshot();
            let bytes = crate::local_primitives::native_capacity::bytes::<u32>(len)?;
            let pressure =
                memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - bytes * 16)?;
            let threshold = memory.snapshot().reserved_bytes;
            let admit = |rows| EpochDomainMap::admit(None, domain, valid, binary, rows, context);
            let one = memory.reserve(1)?;
            assert!(admit(len)?.is_none());
            drop(one);
            assert!(admit(len - 1)?.is_none());
            let slots = admit(len)?.expect("exactly enough headroom");
            assert_eq!(memory.snapshot().reserved_bytes, threshold + bytes);
            assert!(slots.into_reusable().is_none());
            assert_eq!(memory.snapshot().reserved_bytes, threshold);
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, snapshot.reserved_bytes);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn large_dictionary(len: usize, changed: bool) -> ArrayRef {
    let domain = VarBinViewArray::from_iter_nullable_str((0..len).map(|key| match key {
        0 | 2 => Some(if changed { "beta" } else { "alpha" }),
        1 => None,
        3 => Some(if changed { "alpha" } else { "beta" }),
        n if n == len - 1 => Some(if changed { "edge two" } else { "edge" }),
        _ => Some("unobserved"),
    }))
    .into_array();
    let last = u32::try_from(len - 1).unwrap();
    let pattern = [Some(0_u32), Some(1), Some(2), None, Some(last), Some(3)];
    let codes =
        PrimitiveArray::from_option_iter(pattern.into_iter().cycle().take(len)).into_array();
    record(vec![
        DictArray::try_new(codes, domain).unwrap().into_array(),
    ])
}

#[test]
fn large_domains_use_transient_slots_and_do_not_alias_changed_codes() {
    let session = ResidentVortexSession::new(128 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let fields = [("k0".into(), DType::Utf8(Nullability::Nullable))];
            let names = ["k0".into()];
            for len in [MAX_EPOCH_DOMAIN_COMPARE_LEN + 1, MAX_EPOCH_DOMAIN_LEN] {
                let mut set = RowSet::new(&fields, &names, context.memory())?;
                for (changed, expected) in [(false, [0, 1, 0, 1, 2, 3]), (true, [3, 1, 3, 1, 4, 0])]
                {
                    let data = large_dictionary(len, changed);
                    #[cfg(debug_assertions)]
                    let observation = super::super::native_relational_observation::Session::start();
                    let mapping = set.intern_batch(data, context, 2)?;
                    assert_eq!(mapping.values.len(), len);
                    assert!(
                        mapping
                            .values
                            .iter()
                            .copied()
                            .eq(expected.into_iter().cycle().take(len))
                    );
                    assert!(set.epoch_domain.is_none());
                    assert_eq!(set.rows(), if changed { 5 } else { 4 });
                    #[cfg(debug_assertions)]
                    {
                        let counts = observation.finish();
                        assert_eq!(counts.key_transient_domain_slots, len as u64);
                        assert_eq!(counts.key_exact_lookups, 5);
                        assert_eq!(counts.key_cache_hits, len as u64 - 5);
                    }
                }
                let repeated = set.intern_batch(
                    words(&[
                        Some("alpha"),
                        None,
                        Some("edge two"),
                        Some("edge"),
                        Some("beta"),
                    ]),
                    context,
                    1,
                )?;
                assert_eq!(repeated.values, [0, 1, 4, 2, 3]);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

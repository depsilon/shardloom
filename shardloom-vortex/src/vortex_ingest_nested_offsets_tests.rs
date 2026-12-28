use super::*;
use vortex::{
    VortexSessionDefault as _,
    array::{
        VortexSessionExecute as _,
        arrays::{
            ConstantArray, ListArray, StructArray, VarBinArray, list::ListArrayExt as _,
            varbin::VarBinArrayExt as _,
        },
        dtype::{FieldNames, PType},
        stats::{Precision, Stat},
    },
};

#[test]
fn list_views_keep_nonmonotone_starts_sizes_validity_and_budget() {
    use vortex::array::arrays::ListViewArray;
    let mut ctx = VortexSession::default().create_execution_ctx();
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let make = |values: &[u64]| {
        PrimitiveArray::from_iter(values.iter().copied().cycle().take(300)).into_array()
    };
    let original = ListViewArray::try_new(
        PrimitiveArray::from_iter(0i32..300).into_array(),
        make(&[290, 0, 5, 0, 300]),
        make(&[3, 2, 9, 3, 0]),
        Validity::from_iter((0..300).map(|n| n % 11 != 0)),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    let pressure = pool.reserve(pool.snapshot().limit_bytes - 128).unwrap();
    assert!(compact(&original, &pool).unwrap().is_none());
    drop(pressure);
    let replacement = compact(&original, &pool).unwrap().unwrap();
    let view = replacement.as_::<ListView>();
    assert_eq!(view.offsets().dtype().as_ptype(), PType::U16);
    assert_eq!(view.sizes().dtype().as_ptype(), PType::U16);
    assert!(ArrayRef::ptr_eq(
        view.elements(),
        original.as_::<ListView>().elements()
    ));
    for row in 0..original.len() {
        assert_eq!(
            replacement.execute_scalar(row, &mut ctx).unwrap(),
            original.execute_scalar(row, &mut ctx).unwrap()
        );
    }
    assert!(pool.snapshot().reserved_bytes > 0);
    drop(replacement);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn offset_width_accounts_for_unreferenced_tail_and_original_lease() {
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let mut ctx = VortexSession::default().create_execution_ctx();
    for (extent, expected) in [
        (255, PType::U8),
        (256, PType::U16),
        (65_535, PType::U16),
        (65_536, PType::U32),
    ] {
        let values = PrimitiveArray::from_iter(0i32..extent).into_array();
        let offsets = PrimitiveArray::from_iter((0i64..=300).map(|i| 1 + i / 2)).into_array();
        let list = ListArray::try_new(
            values.clone(),
            offsets,
            Validity::from_iter((0..300).map(|i| i % 4 != 0)),
            &mut ctx,
        )
        .unwrap()
        .into_array();
        list.statistics()
            .set(Stat::NullCount, Precision::exact(75u64));
        let replacement = compact(&list, &pool).unwrap().unwrap();
        assert_eq!(replacement.dtype(), list.dtype());
        assert_eq!(
            replacement.statistics().to_owned().get(Stat::NullCount),
            Precision::exact(75u64)
        );
        let result = replacement.as_::<List>();
        assert!(ArrayRef::ptr_eq(result.elements(), &values));
        assert_eq!(result.offsets().dtype().as_ptype(), expected);
        assert!(
            result
                .list_validity()
                .mask_eq(&list.as_::<List>().list_validity(), 300, &mut ctx)
                .unwrap()
        );
        let offsets = result.offsets();
        for row in 0..=300 {
            assert_eq!(
                offsets
                    .execute_scalar(row, &mut ctx)
                    .unwrap()
                    .as_primitive()
                    .as_::<usize>(),
                Some(1 + row / 2)
            );
        }
        let retained = result.offsets().clone();
        drop(replacement);
        assert_eq!(
            pool.snapshot().reserved_bytes,
            allocation_capacity(
                expected.byte_width() * 301,
                Alignment::new(expected.byte_width()),
            )
            .unwrap()
        );
        drop(retained);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn unsupported_or_unaffordable_coordinates_keep_the_original_owner() {
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let offsets = PrimitiveArray::from_iter(0u64..=300).into_array();
    let held = pool.reserve((1 << 20) - 3000).unwrap();
    let before = pool.snapshot();
    assert!(narrow(&offsets, 300, &pool).unwrap().is_none());
    assert_eq!(pool.snapshot(), before);
    drop(held);
    for unchanged in [
        PrimitiveArray::from_iter(0u16..=300).into_array(),
        ConstantArray::new(0i64, 301).into_array(),
        PrimitiveArray::from_option_iter([Some(0i64), None]).into_array(),
    ] {
        assert!(narrow(&unchanged, 300, &pool).unwrap().is_none());
    }
    assert!(narrow(&offsets, usize::MAX, &pool).unwrap().is_none());
    assert!(
        narrow(
            &PrimitiveArray::from_iter([-1i32, 0]).into_array(),
            300,
            &pool
        )
        .is_err()
    );
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn wide_records_reserve_the_exact_slot_capacity_and_decline_under_pressure() {
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let original = vec![None; ArraySlots::new().capacity() + 1];
    let size = size_of_val(original.as_slice()) as u64;
    let (slots, credit) = record_slots(&original, &pool).unwrap().unwrap();
    assert_eq!(slots.len(), original.len());
    assert_eq!(slots.capacity(), original.len());
    assert_eq!(pool.snapshot().reserved_bytes, size);
    drop((slots, credit));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    let held = pool.reserve((1 << 20) - size * 8).unwrap();
    let before = pool.snapshot();
    assert!(record_slots(&original, &pool).unwrap().is_none());
    let (inline, lease) = record_slots(&original[..1], &pool).unwrap().unwrap();
    assert!(!inline.spilled());
    assert!(lease.is_none());
    assert_eq!(pool.snapshot(), before);
    drop(held);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn binary_slices_keep_byte_owner_child_order_and_both_masks() {
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let mut ctx = VortexSession::default().create_execution_ctx();
    let child_validity = Validity::from_iter((0..300).map(|i| i % 7 != 1));
    let parent_validity = Validity::from_iter((0..300).map(|i| i % 3 != 0));
    let bytes = Buffer::from(vec![0xffu8; 65_536]);
    let binary = VarBinArray::try_new(
        PrimitiveArray::from_iter(1u64..=301).into_array(),
        bytes.clone(),
        DType::Binary(vortex::array::dtype::Nullability::Nullable),
        child_validity.clone(),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    let values = PrimitiveArray::from_iter(1i32..=300).into_array();
    let record = StructArray::try_new(
        FieldNames::from(["first", "number", "second"]),
        [binary.clone(), values.clone(), binary],
        300,
        parent_validity.clone(),
    )
    .unwrap()
    .into_array();
    let result = compact(&record, &pool).unwrap().unwrap();
    assert_eq!(result.dtype(), record.dtype());
    let fields = result.as_::<Struct>();
    assert!(
        fields
            .struct_validity()
            .mask_eq(&parent_validity, 300, &mut ctx)
            .unwrap()
    );
    assert!(ArrayRef::ptr_eq(fields.unmasked_field(1), &values));
    for index in [0, 2] {
        let field = fields.unmasked_field(index).as_::<VarBin>();
        assert!(
            field
                .varbin_validity()
                .mask_eq(&child_validity, 300, &mut ctx)
                .unwrap()
        );
        assert_eq!(field.bytes().as_ptr(), bytes.as_ptr());
        assert_eq!(
            field.offsets().as_::<Primitive>().as_slice::<u32>(),
            &(1u32..=301).collect::<Vec<_>>()
        );
    }
    assert!(compact(&result, &pool).unwrap().is_none());
    drop(result);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn only_offsets_change_under_a_null_record_and_owners_survive_to_the_last_clone() {
    use vortex::array::dtype::Nullability;
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let mut ctx = VortexSession::default().create_execution_ctx();
    let mut bytes = vec![b'a'; 300];
    bytes[9] = 0xff;
    let binary = VarBinArray::try_new(
        PrimitiveArray::from_iter(0u64..=300).into_array(),
        Buffer::from(bytes),
        DType::Binary(Nullability::NonNullable),
        Validity::NonNullable,
        &mut ctx,
    )
    .unwrap();
    let slots = binary.slots().iter().cloned().collect();
    let text = VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        300,
        binary.into_data(),
        slots,
    ))
    .unwrap()
    .into_array();
    let lease = Arc::new(pool.reserve(4096).unwrap());
    let observed = Arc::downgrade(&lease);
    let record = StructArray::try_new(
        FieldNames::from(["label"]),
        [text],
        300,
        Validity::from_iter((0..300).map(|i| i != 9)),
    )
    .unwrap()
    .into_array()
    .with_retained_owner(lease)
    .unwrap();
    let compacted = compact(&record, &pool).unwrap().unwrap();
    let last = compacted.clone();
    drop((compacted, record));
    assert!(observed.upgrade().is_some());
    let record = last.as_::<Struct>();
    let field = record.unmasked_field(0).as_::<VarBin>();
    assert!(
        !record
            .struct_validity()
            .execute_is_valid(9, &mut ctx)
            .unwrap()
    );
    assert_eq!(field.offsets().dtype().as_ptype(), PType::U16);
    assert_eq!(field.bytes()[9], 0xff);
    drop(last);
    assert!(observed.upgrade().is_none());
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

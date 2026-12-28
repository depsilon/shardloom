use super::*;
use vortex::array::optimizer::ArrayOptimizer as _;

#[path = "native_provider_zstd_workspace_tests.rs"]
mod workspace_tests;

#[path = "native_provider_zstd_filter_tests.rs"]
mod filter_tests;

#[path = "native_provider_zstd_compression_tests.rs"]
mod compression_tests;

#[path = "native_provider_zstd_compression_cost_tests.rs"]
mod compression_cost_tests;

#[path = "native_provider_zstd_metadata_tests.rs"]
mod metadata_tests;

use vortex::{
    VortexSessionDefault as _,
    array::{
        ArrayContext, VortexSessionExecute as _,
        arrays::ChunkedArray,
        builders::VarBinViewBuilder,
        builtins::ArrayBuiltins as _,
        dtype::{Nullability, PType},
        memory::HostMemorySessionExt as _,
        serde::{SerializeOptions, SerializedArray},
    },
    buffer::ByteBufferMut,
    encodings::zstd::{Zstd, ZstdData, ZstdMetadata},
    session::registry::ReadContext,
};

/// Build an explicit wire fixture through the public metadata decoder. This
/// keeps corruption tests independent of the provider's private mutable fields.
fn metadata_fixture(dictionary_bytes: usize, frames: &[(u64, u64)]) -> ZstdMetadata {
    use vortex::array::{DeserializeMetadata as _, ProstMetadata};

    fn varint(mut value: u64, bytes: &mut Vec<u8>) {
        while value >= 128 {
            bytes.push(u8::try_from(value & 0x7f).unwrap() | 0x80);
            value >>= 7;
        }
        bytes.push(u8::try_from(value).unwrap());
    }

    let mut wire = vec![0x08];
    varint(
        u64::from(u32::try_from(dictionary_bytes).unwrap()),
        &mut wire,
    );
    for &(uncompressed, values) in frames {
        let mut frame = vec![0x08];
        varint(uncompressed, &mut frame);
        frame.push(0x10);
        varint(values, &mut frame);
        wire.push(0x12);
        varint(u64::try_from(frame.len()).unwrap(), &mut wire);
        wire.extend(frame);
    }
    ProstMetadata::<ZstdMetadata>::deserialize(&wire).unwrap()
}

fn session(memory: &LiveMemoryPool) -> VortexSession {
    let session = VortexSession::default().with_host_allocator(Arc::new(
        crate::owned_buffers::ReservedHostAllocator::new(memory.clone()),
    ));
    install(&session, memory.clone());
    session
}

fn primitive(values: &PrimitiveArray) -> ArrayRef {
    let mut ctx = VortexSession::default().create_execution_ctx();
    let data = ZstdData::from_primitive_without_dict(values, 0, 8, &mut ctx).unwrap();
    Zstd::try_new(values.dtype().clone(), data, values.validity().unwrap())
        .unwrap()
        .into_array()
}

fn strings(values: &VarBinViewArray) -> ArrayRef {
    let mut ctx = VortexSession::default().create_execution_ctx();
    Zstd::from_var_bin_view_without_dict(values, 0, 4, &mut ctx)
        .unwrap()
        .into_array()
}

#[test]
fn native_zstd_root_denial_is_typed_and_payload_credit_follows_slices() {
    let encoded = primitive(&PrimitiveArray::from_iter(0i64..33));
    // Non-null Zstd has no child, so this exercises the root decoder itself.
    assert!(encoded.children().is_empty());
    let memory = LiveMemoryPool::new(1).unwrap();
    let session = session(&memory);
    let error = encoded
        .clone()
        .execute::<PrimitiveArray>(&mut session.create_execution_ctx())
        .unwrap_err();
    assert!(crate::owned_buffers::is_owned_reservation_denial(&error));
    assert_eq!(memory.snapshot().peak_reserved_bytes, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = self::session(&memory);
    let output = encoded
        .slice(9..14)
        .unwrap()
        .execute::<PrimitiveArray>(&mut session.create_execution_ctx())
        .unwrap();
    assert_eq!(output.as_slice::<i64>(), &[9, 10, 11, 12, 13]);
    let bytes = output.as_ref().buffers()[0].clone();
    let escaped = bytes.slice(8..16);
    let retained = memory.snapshot().reserved_bytes;
    assert!(retained >= 5 * 8 + 256);
    assert!(retained < 33 * 8 + 256);
    drop(output);
    drop(bytes);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, retained);
    assert_eq!(escaped.as_slice(), 10i64.to_ne_bytes());
    drop(escaped);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_nullable_primitive_scatter_is_reserved_and_exact() {
    let expected = [Some(-9i64), None, Some(i64::MAX), Some(0), None];
    let encoded = primitive(&PrimitiveArray::from_option_iter(expected));
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = session(&memory);
    let mut ctx = session.create_execution_ctx();
    let output = encoded.clone().execute::<PrimitiveArray>(&mut ctx).unwrap();
    let mask = output
        .validity()
        .unwrap()
        .execute_mask(output.len(), &mut ctx)
        .unwrap();
    for (index, value) in expected.iter().enumerate() {
        assert_eq!(mask.value(index), value.is_some());
        if let Some(value) = value {
            assert_eq!(output.as_slice::<i64>()[index], *value);
        }
    }
    assert_eq!(memory.snapshot().reserved_bytes, 5 * 8 + 256);
    assert!(memory.snapshot().peak_reserved_bytes > memory.snapshot().reserved_bytes);
    let peak = memory.snapshot().peak_reserved_bytes;
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let denied = LiveMemoryPool::new(peak - 1).unwrap();
    let error = encoded
        .execute::<PrimitiveArray>(&mut self::session(&denied).create_execution_ctx())
        .unwrap_err();
    assert!(crate::owned_buffers::is_owned_reservation_denial(&error));
    assert_eq!(denied.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_string_views_and_scalar_keep_their_native_owners() {
    let values: Vec<String> = (0..21)
        .map(|index| format!("native long Unicode λ value {index:03}"))
        .collect();
    let encoded = strings(&VarBinViewArray::from_iter_str(
        values.iter().map(String::as_str),
    ));
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = session(&memory);
    let mut ctx = session.create_execution_ctx();
    let output = encoded
        .slice(5..10)
        .unwrap()
        .execute::<VarBinViewArray>(&mut ctx)
        .unwrap();
    for (index, expected) in values[5..10].iter().enumerate() {
        assert_eq!(output.bytes_at(index).as_slice(), expected.as_bytes());
    }
    let data = output.data_buffers()[0].as_host().clone();
    let views = output.views_handle().as_host().clone();
    let retained = memory.snapshot().reserved_bytes;
    let table = output.metadata_capacity_bytes() as u64;
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, retained - table);
    drop(views);
    assert!(memory.snapshot().reserved_bytes > 0);
    assert!(memory.snapshot().reserved_bytes < retained);
    drop(data);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let scalar = encoded.execute_scalar(9, &mut ctx).unwrap();
    assert_eq!(scalar.as_utf8().value().unwrap().as_str(), values[9]);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(ctx);
    drop(session);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(scalar);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_text_reconstruction_preserves_nullable_slices_and_payload_credit() {
    use vortex::array::arrays::varbinview::VarBinViewArrayExt;

    let long = "native Unicode λ ".repeat(16);
    let expected = [
        Some("outside"),
        None,
        Some(long.as_str()),
        Some("λ猫"),
        None,
        Some(""),
        Some("twelve-bytes!"),
        Some("tail outside selection"),
    ];
    let encoded = strings(&VarBinViewArray::from_iter_nullable_str(expected));
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = session(&memory);
    let mut ctx = session.create_execution_ctx();
    let output = encoded
        .slice(1..7)
        .unwrap()
        .execute::<VarBinViewArray>(&mut ctx)
        .unwrap();
    let mask = output
        .validity()
        .unwrap()
        .execute_mask(6, &mut ctx)
        .unwrap();
    for (row, expected) in expected[1..7].iter().enumerate() {
        assert_eq!(mask.value(row), expected.is_some());
        assert_eq!(output.utf8_slice_at(row).unwrap(), expected.unwrap_or(""));
    }
    let held = output.utf8_buffer_at(1).unwrap();
    let peak = memory.snapshot().peak_reserved_bytes;
    let retained = memory.snapshot().reserved_bytes;
    assert!(retained >= long.len() as u64 + 6 * 16);
    drop(mask);
    drop(output);
    drop(ctx);
    drop(session);
    assert_eq!(held.as_str(), long);
    // The selected range intersects both frames. Its sliced buffer must retain the full
    // decompressed allocation, including the unselected first and last values.
    let full_payload = expected
        .iter()
        .flatten()
        .map(|value| value.len() + 4)
        .sum::<usize>();
    assert_eq!(memory.snapshot().reserved_bytes, full_payload as u64 + 256);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let denied = LiveMemoryPool::new(peak - 1).unwrap();
    let error = encoded
        .slice(1..7)
        .unwrap()
        .execute::<VarBinViewArray>(&mut self::session(&denied).create_execution_ctx())
        .unwrap_err();
    assert!(crate::owned_buffers::is_owned_reservation_denial(&error));
    assert_eq!(denied.snapshot().reserved_bytes, 0);

    // Reuse the same compressed input: normalization affected only the fresh output allocation.
    let fresh = LiveMemoryPool::new(1 << 20).unwrap();
    let mut ctx = self::session(&fresh).create_execution_ctx();
    let whole = encoded.execute::<VarBinViewArray>(&mut ctx).unwrap();
    for (row, expected) in expected.iter().enumerate() {
        assert_eq!(whole.utf8_slice_at(row).unwrap(), expected.unwrap_or(""));
    }
    drop(whole);
    assert_eq!(fresh.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_all_null_output_has_accounted_canonical_storage() {
    for dtype in [
        DType::Primitive(PType::I64, Nullability::Nullable),
        DType::Utf8(Nullability::Nullable),
    ] {
        let input = Zstd::try_new(
            dtype.clone(),
            ZstdData::new(None, vec![], ZstdMetadata::default(), 9),
            Validity::AllInvalid,
        )
        .unwrap()
        .into_array();
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let session = session(&memory);
        let mut ctx = session.create_execution_ctx();
        let output = input
            .execute::<vortex::array::Canonical>(&mut ctx)
            .unwrap()
            .into_array();
        assert_eq!(output.dtype(), &dtype);
        assert_eq!(output.len(), 9);
        assert!(
            output
                .validity()
                .unwrap()
                .execute_mask(9, &mut ctx)
                .unwrap()
                .all_false()
        );
        let width = if dtype.is_primitive() { 8 } else { 16 };
        assert_eq!(memory.snapshot().reserved_bytes, 9 * width + 256);
        drop(output);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_zstd_nullable_binary_preserves_bytes_and_releases_failed_scatter() {
    let long = [0xffu8, 0x80, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 0xfe];
    let expected = [Some(long.as_slice()), None, Some(b"".as_slice()), None];
    let encoded = strings(&VarBinViewArray::from_iter_nullable_bin(expected));
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = session(&memory);
    let mut ctx = session.create_execution_ctx();
    let output = encoded
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)
        .unwrap();
    let mask = output
        .validity()
        .unwrap()
        .execute_mask(4, &mut ctx)
        .unwrap();
    for (index, expected) in expected.iter().enumerate() {
        assert_eq!(mask.value(index), expected.is_some());
        if let Some(bytes) = expected {
            assert_eq!(output.bytes_at(index).as_slice(), *bytes);
        }
    }
    let retained = memory.snapshot().reserved_bytes;
    let table = output.metadata_capacity_bytes() as u64;
    let peak = memory.snapshot().peak_reserved_bytes;
    assert!(peak > retained);
    let payload = output.data_buffers()[0].as_host().clone();
    let views = output.views_handle().as_host().clone();
    drop(output);
    drop(ctx);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, retained - table);
    drop(payload);
    assert_eq!(memory.snapshot().reserved_bytes, 4 * 16 + 256);
    drop(views);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let denied = LiveMemoryPool::new(peak - 1).unwrap();
    let error = encoded
        .execute::<VarBinViewArray>(&mut self::session(&denied).create_execution_ctx())
        .unwrap_err();
    assert!(crate::owned_buffers::is_owned_reservation_denial(&error));
    assert!(denied.snapshot().peak_reserved_bytes > 0);
    assert_eq!(denied.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_chunked_strings_own_payload_views_and_validity() {
    let first = [Some("first long Unicode λ value"), None, Some("")];
    let second = [None, Some("second long Unicode λ value")];
    let dtype = DType::Utf8(Nullability::Nullable);
    let input = ChunkedArray::try_new(
        vec![
            strings(&VarBinViewArray::from_iter_nullable_str(first)),
            VarBinViewArray::from_iter_nullable_str([Some("inline")]).into_array(),
            strings(&VarBinViewArray::from_iter_nullable_str(second)),
        ],
        dtype.clone(),
    )
    .unwrap()
    .into_array();
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = session(&memory);
    let mut ctx = session.create_execution_ctx();
    let output = input.clone().execute::<VarBinViewArray>(&mut ctx).unwrap();
    let expected = first.into_iter().chain([Some("inline")]).chain(second);
    let mask = output
        .validity()
        .unwrap()
        .execute_mask(6, &mut ctx)
        .unwrap();
    for (index, expected) in expected.enumerate() {
        assert_eq!(mask.value(index), expected.is_some());
        if let Some(value) = expected {
            assert_eq!(output.bytes_at(index).as_slice(), value.as_bytes());
        }
    }
    let data: Vec<_> = output
        .data_buffers()
        .iter()
        .map(|v| v.as_host().clone())
        .collect();
    let payload = data
        .iter()
        .map(|v| u64::try_from(v.len()).unwrap() + 256)
        .sum::<u64>();
    let views_credit = 6 * 16 + 16;
    let validity_credit = 1 + 256;
    assert_eq!(
        memory.snapshot().reserved_bytes,
        payload + views_credit + validity_credit + output.metadata_capacity_bytes() as u64
    );
    let views = output.views_handle().as_host().clone();
    let Validity::Array(validity) = output.validity().unwrap() else {
        panic!("mixed chunk validity must retain a bitmap")
    };
    drop(mask);
    drop(output);
    drop(ctx);
    drop(session);
    drop(data);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        views_credit + validity_credit
    );
    drop(views);
    assert_eq!(memory.snapshot().reserved_bytes, validity_credit);
    drop(validity);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let denied = LiveMemoryPool::new(views_credit + validity_credit - 1).unwrap();
    let error = input
        .execute::<VarBinViewArray>(&mut self::session(&denied).create_execution_ctx())
        .unwrap_err();
    assert!(crate::owned_buffers::is_owned_reservation_denial(&error));
    assert_eq!(denied.snapshot().peak_reserved_bytes, 0);
}

#[test]
fn native_zstd_direct_append_uses_the_same_payload_admission() {
    let values = [Some("native append long value"), None, Some("λ")];
    let input = strings(&VarBinViewArray::from_iter_nullable_str(values));
    let denied = LiveMemoryPool::new(1).unwrap();
    let mut builder = VarBinViewBuilder::with_capacity_in(
        input.dtype().clone(),
        input.len(),
        vortex::buffer::BufferAllocatorRef::statically_allocated(),
    );
    let error = input
        .append_to_builder(&mut builder, &mut session(&denied).create_execution_ctx())
        .unwrap_err();
    assert!(crate::owned_buffers::is_owned_reservation_denial(&error));
    assert_eq!(denied.snapshot().reserved_bytes, 0);

    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    input
        .append_to_builder(&mut builder, &mut session(&memory).create_execution_ctx())
        .unwrap();
    let output = builder.finish_into_varbinview();
    assert_eq!(output.len(), 3);
    assert_eq!(output.bytes_at(0).as_slice(), values[0].unwrap().as_bytes());
    assert_eq!(output.bytes_at(2).as_slice(), values[2].unwrap().as_bytes());
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_preserves_native_cast_and_serialization_identity() {
    let input = primitive(&PrimitiveArray::from_iter(0i64..33));
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let control = VortexSession::default();
    let cast = input
        .cast(dtype.clone())
        .unwrap()
        .optimize_ctx(&control)
        .unwrap();
    assert!(cast.is::<Zstd>());
    let sliced = cast.slice(9..14).unwrap().optimize_ctx(&control).unwrap();
    assert!(sliced.is::<Zstd>());
    let context = ArrayContext::empty();
    let mut bytes = ByteBufferMut::empty();
    for buffer in cast
        .serialize(&context, &control, &SerializeOptions::default())
        .unwrap()
    {
        bytes.extend_from_slice(buffer.as_ref());
    }
    let decoded = SerializedArray::try_from(bytes.freeze())
        .unwrap()
        .decode(
            &dtype,
            cast.len(),
            &ReadContext::new(context.to_ids()),
            &control,
        )
        .unwrap();
    assert!(decoded.is::<Zstd>());
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let mut ctx = session(&memory).create_execution_ctx();
    let output = decoded
        .slice(9..14)
        .unwrap()
        .execute::<PrimitiveArray>(&mut ctx)
        .unwrap();
    assert_eq!(output.dtype(), &dtype);
    assert_eq!(output.as_slice::<i64>(), &[9, 10, 11, 12, 13]);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_corrupt_frame_releases_its_admitted_payload() {
    let input = primitive(&PrimitiveArray::from_iter(0i64..33));
    let mut parts = input
        .as_::<Zstd>()
        .data()
        .clone()
        .into_parts(Validity::NonNullable);
    let frame = &parts.frames[0];
    parts.frames[0] = frame.slice(..frame.len() - 1);
    let corrupt = Zstd::try_new(
        input.dtype().clone(),
        ZstdData::new(parts.dictionary, parts.frames, parts.metadata, parts.n_rows),
        parts.validity,
    )
    .unwrap()
    .into_array();
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let error = corrupt
        .execute::<PrimitiveArray>(&mut session(&memory).create_execution_ctx())
        .unwrap_err();
    assert!(!crate::owned_buffers::is_owned_reservation_denial(&error));
    assert!(memory.snapshot().peak_reserved_bytes > 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_zstd_nullable_float_values_preserve_bits() {
    let bits = [
        0u64,
        1 << 63,
        0x7ff8_0000_0000_0123,
        0x7ff0_0000_0000_0000,
        1,
    ];
    let values = [
        Some(f64::from_bits(bits[0])),
        None,
        Some(f64::from_bits(bits[1])),
        Some(f64::from_bits(bits[2])),
        Some(f64::from_bits(bits[3])),
        Some(f64::from_bits(bits[4])),
    ];
    let encoded = primitive(&PrimitiveArray::from_option_iter(values));
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let output = encoded
        .execute::<PrimitiveArray>(&mut session(&memory).create_execution_ctx())
        .unwrap();
    for (index, expected) in values.iter().enumerate() {
        if let Some(expected) = expected {
            assert_eq!(
                output.as_slice::<f64>()[index].to_bits(),
                expected.to_bits()
            );
        }
    }
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

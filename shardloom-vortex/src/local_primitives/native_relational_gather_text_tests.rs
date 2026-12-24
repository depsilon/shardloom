//! Cross-chunk reads from actual Vortex codecs, including invalid escapes.
use super::super::{Batch, Table, failed, vortex_error};
use crate::resident_session::{NativeExecutionContext, ResidentVortexSession};
use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    VortexSessionDefault as _,
    array::{
        ArrayRef, IntoArray as _, VortexSessionExecute as _,
        arrays::{PrimitiveArray, StructArray, VarBinArray, VarBinViewArray},
        dtype::{DType, FieldNames, Nullability},
        validity::Validity,
    },
    buffer::Buffer,
    encodings::fsst::{FSST, fsst_compress, fsst_train_compressor},
    session::VortexSession,
};
use vortex_onpair::{DEFAULT_CONFIG, OnPair, onpair_compress};

fn push(
    table: &mut Table,
    columns: Vec<ArrayRef>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let rows = columns[0].len();
    let fields = if columns.len() == 1 {
        FieldNames::from(["value"])
    } else {
        FieldNames::from(["value", "other"])
    };
    let batch = StructArray::new(fields, columns, rows, Validity::NonNullable).into_array();
    table.push(Batch::new(batch, &[], context)?)?;
    Ok(())
}

fn encode(values: &[&str], use_tokens: bool) -> ArrayRef {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let text = VarBinViewArray::from_iter_str(values.iter().copied()).into_array();
    if use_tokens {
        onpair_compress(&text, DEFAULT_CONFIG, &mut ctx).unwrap()
    } else {
        let compressor = fsst_train_compressor(&text, &mut ctx).unwrap();
        fsst_compress(&text, &compressor, &mut ctx)
            .unwrap()
            .into_array()
    }
}

fn check(
    output: &ArrayRef,
    expected: &[Option<&str>],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let mut execution = context.native_session().create_execution_ctx();
    assert_eq!(output.len(), expected.len());
    for (row, wanted) in expected.iter().enumerate() {
        let value = output
            .execute_scalar(row, &mut execution)
            .map_err(vortex_error)?;
        assert_eq!(
            value
                .as_utf8()
                .value()
                .map(vortex::buffer::BufferString::as_str),
            *wanted
        );
    }
    Ok(())
}

#[test]
fn mixed_tokens_symbols_and_gaps_preserve_masks_order_field_identity_and_ownership() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            let words = ["skip", "", "aλ🙂", "repeat æ", "end", "skip again"];
            let others = ["skip", "é", "雪", "z", "alternate", "skip again"];
            for tokens in [false, true, true] {
                let start = usize::from(!tokens);
                let end = if tokens { 3 } else { 5 };
                let part = |values: &[&str]| encode(values, tokens).slice(start..end).unwrap();
                push(&mut table, vec![part(&words), part(&others)], context)?;
            }
            let rows = [Some(9), None, Some(1), Some(7), Some(0), Some(3), Some(9)];
            let before = memory.snapshot();
            let dtype = DType::Utf8(Nullability::Nullable);
            let gather = table.gather(&rows, true, context)?;
            let expected = [
                Some("aλ🙂"),
                None,
                Some("aλ🙂"),
                Some("skip"),
                Some(""),
                Some("end"),
                Some("aλ🙂"),
            ];
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let output = gather.column("value", &dtype, context)?;
            check(&output, &expected, context)?;
            let reused = gather.column("value", &dtype, context)?;
            check(&reused, &expected, context)?;
            #[cfg(debug_assertions)]
            {
                let counts = work.finish();
                assert_eq!(counts.text_gather_preparations, 2);
                assert_eq!(counts.text_gather_encoded_rows, 12);
            }
            let other = gather.column("other", &dtype, context)?;
            check(
                &other,
                &[
                    Some("雪"),
                    None,
                    Some("雪"),
                    Some("skip"),
                    Some("é"),
                    Some("alternate"),
                    Some("雪"),
                ],
                context,
            )?;
            drop((other, reused, gather));
            drop(table);
            check(&output, &expected, context)?;
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn escaped(rows: &[&[u8]], lengths: &[u32]) -> ArrayRef {
    let mut ctx = VortexSession::default().create_execution_ctx();
    FSST::try_new(
        DType::Utf8(Nullability::NonNullable),
        Buffer::empty(),
        Buffer::empty(),
        VarBinArray::from_iter(
            rows.iter().copied().map(Some),
            DType::Binary(Nullability::NonNullable),
        ),
        PrimitiveArray::from_iter(lengths.iter().copied()).into_array(),
        &mut ctx,
    )
    .unwrap()
    .into_array()
}

#[test]
fn selected_text_checks_only_requested_rows_including_empty_rows_and_invalid_escapes() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for (bad, length, reason) in [
        (&[255_u8][..], 1, "truncated escape"),
        (&[255, 255], 1, "invalid selected UTF-8"),
        (&[255, b'!'], 0, "row length"),
        (&[7_u8], 1, "no populated symbol"),
    ] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let dtype = DType::Utf8(Nullability::NonNullable);
                let mut table = Table::new(context.memory())?;
                push(
                    &mut table,
                    vec![escaped(&[&[255, b'a'], bad], &[1, length])],
                    context,
                )?;
                push(
                    &mut table,
                    vec![escaped(&[&[], &[255, b'b']], &[0, 1])],
                    context,
                )?;
                let output = table
                    .gather(&[3, 0, 2, 0], false, context)?
                    .column("value", &dtype, context)?;
                check(
                    &output,
                    &[Some("b"), Some("a"), Some(""), Some("a")],
                    context,
                )?;
                let held = memory.snapshot().reserved_bytes;
                let error = table
                    .gather(&[3, 1, 2], false, context)?
                    .column("value", &dtype, context)
                    .unwrap_err();
                assert!(error.to_string().contains(reason), "{error}");
                assert_eq!(memory.snapshot().reserved_bytes, held);
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn token_validation_is_limited_to_requested_rows_and_honors_source_nullability() {
    use vortex::{array::buffer::BufferHandle, buffer::ByteBuffer};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut bytes = b"a\xffb".to_vec();
            bytes.resize(19, 0);
            let build = |nullability, validity| {
                OnPair::try_new(
                    DType::Utf8(nullability),
                    BufferHandle::new_host(ByteBuffer::from(bytes.clone())),
                    PrimitiveArray::from_iter([0_u16, 1, 2, 3]).into_array(),
                    PrimitiveArray::from_iter([0_u16, 1, u16::MAX, 2]).into_array(),
                    PrimitiveArray::from_iter([0_u16, 1, 2, 3, 4]).into_array(),
                    PrimitiveArray::from_iter([1_u16; 4]).into_array(),
                    validity,
                )
                .unwrap()
                .into_array()
            };
            assert!(!super::Prepared::supports(&build(
                Nullability::Nullable,
                Validity::AllValid,
            )));
            let mut table = Table::new(context.memory())?;
            for _ in 0..2 {
                push(
                    &mut table,
                    vec![build(Nullability::NonNullable, Validity::NonNullable)],
                    context,
                )?;
            }
            let dtype = DType::Utf8(Nullability::NonNullable);
            let output = table
                .gather(&[7, 0, 4, 3], false, context)?
                .column("value", &dtype, context)?;
            check(
                &output,
                &[Some("b"), Some("a"), Some("a"), Some("b")],
                context,
            )?;
            let held = memory.snapshot().reserved_bytes;
            for (rows, reason) in [
                ([7, 1, 6], "invalid selected UTF-8"),
                ([4, 2, 5], "selected text code exceeds dictionary"),
            ] {
                let error = table
                    .gather(&rows, false, context)?
                    .column("value", &dtype, context)
                    .unwrap_err();
                assert!(error.to_string().contains(reason), "{error}");
                assert_eq!(memory.snapshot().reserved_bytes, held);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn selected_text_declines_under_pressure_and_honors_cancellation_without_leaks() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let cancellation = CancellationToken::default();
    let result = session.with_native_execution_context(&cancellation, |context| {
        let mut table = Table::new(context.memory())?;
        for _ in 0..2 {
            push(&mut table, vec![encode(&["one", "two"], false)], context)?;
        }
        let gather = table.gather(&[2, 1, 2], false, context)?;
        let dtype = DType::Utf8(Nullability::NonNullable);
        let budget = memory.snapshot();
        let pressure = memory.reserve(budget.limit_bytes - budget.reserved_bytes - 1024)?;
        let segment = &table.segments.values[0];
        let field = super::super::logical_field_from_native_array(&segment.batch.array, "value")?;
        let mut execution = context.native_session().create_execution_ctx();
        assert!(super::Prepared::bind(&field, &mut execution, context.memory(), 2)?.is_none());
        drop(pressure);
        assert_eq!(
            memory.snapshot().denied_reservations,
            budget.denied_reservations
        );
        cancellation.cancel();
        if !matches!(
            gather.column("value", &dtype, context),
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ) {
            return Err(failed("expected cancelled text selection"));
        }
        Ok(())
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

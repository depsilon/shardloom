use super::*;
use crate::writer_physical::more_than_half_distinct;
use vortex::{
    VortexSessionDefault as _,
    array::{
        IntoArray as _, VortexSessionExecute as _,
        arrays::{Constant, PrimitiveArray, StructArray, VarBinArray},
        dtype::FieldNames,
        validity::Validity,
    },
    file::{OpenOptionsSessionExt as _, WriteOptionsSessionExt as _},
    io::{
        runtime::{BlockingRuntime as _, current::CurrentThreadRuntime},
        session::RuntimeSessionExt as _,
    },
    layout::layouts::{
        dict::writer::{DictLayoutOptions, DictStrategy},
        flat::writer::FlatLayoutStrategy,
    },
};

use crate::physical_encoding_inventory::{
    PhysicalEncodingInspectionLimits, inspect_physical_encodings,
};

fn write(
    array: &ArrayRef,
    strategy: Arc<dyn LayoutStrategy>,
    session: &VortexSession,
    runtime: &CurrentThreadRuntime,
) -> vortex::file::VortexFile {
    let bytes = write_bytes(array, strategy, session, runtime);
    session.open_options().open_buffer(bytes).unwrap()
}

fn write_bytes(
    array: &ArrayRef,
    strategy: Arc<dyn LayoutStrategy>,
    session: &VortexSession,
    runtime: &CurrentThreadRuntime,
) -> Vec<u8> {
    let mut bytes = Vec::new();
    session
        .write_options()
        .with_strategy(strategy)
        .blocking(runtime)
        .write(&mut bytes, array.to_array_iterator())
        .unwrap();
    bytes
}

fn original_probe(
    session: &VortexSession,
    allowed: &HashSet<ArrayId>,
) -> Arc<dyn CompressorPlugin> {
    let compressor = restricted_compressor(session, allowed);
    Arc::new(move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| compressor.compress(chunk, ctx))
}

fn primitive_probe_inputs() -> Vec<ArrayRef> {
    vec![
        PrimitiveArray::new(vec![73_i64; 4096], Validity::NonNullable).into_array(),
        PrimitiveArray::from_option_iter((0..4096).map(|row| match row % 4 {
            0 => Some(i64::MIN),
            1 => None,
            2 => Some(i64::MAX),
            _ => Some(9_007_199_254_740_993),
        }))
        .into_array(),
        PrimitiveArray::from_option_iter((0..4096).map(|row| match row % 4 {
            0 => Some(u64::MAX),
            1 => None,
            2 => Some(0),
            _ => Some(9_007_199_254_740_993),
        }))
        .into_array(),
        PrimitiveArray::from_option_iter((0..4096).map(|row| match row % 6 {
            0 => Some(f64::MIN),
            1 => None,
            2 => Some(f64::MAX),
            3 => Some(-0.0),
            4 => Some(0.0),
            _ => Some(0.125),
        }))
        .into_array(),
        PrimitiveArray::from_option_iter([None::<i64>; 128]).into_array(),
        PrimitiveArray::new(Vec::<u64>::new(), Validity::NonNullable).into_array(),
        PrimitiveArray::new((0_i64..4096).collect::<Vec<_>>(), Validity::NonNullable).into_array(),
    ]
}

#[test]
fn omitted_primitive_probe_preserves_dictionary_decisions_and_existing_encoded_routes() {
    let session = VortexSession::default();
    let timings = IngestStageTimings::default();
    let allowed = HashSet::new();
    let original = original_probe(&session, &allowed);
    let candidate = measured_probe(&session, &allowed, timings.clone());
    let mut ctx = session.create_execution_ctx();
    let inputs = primitive_probe_inputs();
    let chunked = inputs
        .iter()
        .map(|input| {
            vortex::array::arrays::ChunkedArray::try_new(
                vec![input.clone(), input.clone()],
                input.dtype().clone(),
            )
            .unwrap()
            .into_array()
        })
        .collect::<Vec<_>>();
    for input in inputs.into_iter().chain(chunked) {
        let expected = original.compress_chunk(&input, &mut ctx).unwrap();
        let actual = candidate.compress_chunk(&input, &mut ctx).unwrap();
        assert!(!expected.is::<Dict>());
        assert_eq!(expected.is::<Dict>(), actual.is::<Dict>());
        assert!(ArrayRef::ptr_eq(&input, &actual));
    }
    let fields = timings
        .snapshot()
        .evidence_fields()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(fields["vortex_ingest_numeric_probe_calls"], "0");

    // An admitted dictionary must still be discovered. An existing dictionary
    // with Dict excluded must still use the provider's original root decision.
    let dictionary_allowed = HashSet::from([Dict.id()]);
    let input = PrimitiveArray::new(
        (0..4096)
            .map(|row| if row % 2 == 0 { i64::MIN } else { i64::MAX })
            .collect::<Vec<_>>(),
        Validity::NonNullable,
    )
    .into_array();
    let dictionary = measured_probe(&session, &dictionary_allowed, timings.clone())
        .compress_chunk(&input, &mut ctx)
        .unwrap();
    assert!(dictionary.is::<Dict>());
    let expected = original.compress_chunk(&dictionary, &mut ctx).unwrap();
    let actual = candidate.compress_chunk(&dictionary, &mut ctx).unwrap();
    assert_eq!(expected.is::<Dict>(), actual.is::<Dict>());
    assert_eq!(expected.encoding_id(), actual.encoding_id());
    let fields = timings
        .snapshot()
        .evidence_fields()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(fields["vortex_ingest_numeric_probe_calls"], "2");

    let text = VarBinArray::from_iter_nonnull(
        std::iter::repeat_n("λ unchanged", 128),
        DType::Utf8(vortex::array::dtype::Nullability::NonNullable),
    )
    .into_array();
    let actual = candidate.compress_chunk(&text, &mut ctx).unwrap();
    assert!(actual.is::<Constant>());
}

#[test]
fn omitted_primitive_probe_keeps_persisted_bytes_statistics_and_complete_values() {
    use vortex::layout::layouts::{
        chunked::writer::ChunkedLayoutStrategy,
        repartition::{RepartitionStrategy, RepartitionWriterOptions},
        zoned::writer::{ZonedLayoutOptions, ZonedStrategy},
    };
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let allowed = HashSet::new();
    let strategy = |probe| {
        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let fallback = RepartitionStrategy::new(
            NumericDataStrategy::with_concurrency(
                ChunkedLayoutStrategy::new(Arc::clone(&flat)),
                1,
                IngestStageTimings::default(),
                &session,
            ),
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: 256,
                block_size_target: Some(2048),
                canonicalize: true,
            },
        );
        let dict = DictStrategy::new(
            Arc::clone(&flat),
            Arc::clone(&flat),
            fallback,
            DictLayoutOptions::default(),
            probe,
        );
        let zoned = ZonedStrategy::new(
            dict,
            flat,
            ZonedLayoutOptions {
                block_size: std::num::NonZeroUsize::new(128).unwrap(),
                concurrency: std::num::NonZeroUsize::new(1).unwrap(),
                ..Default::default()
            },
        );
        Arc::new(RepartitionStrategy::new(
            zoned,
            RepartitionWriterOptions {
                block_size_minimum: 0,
                block_len_multiple: 128,
                block_size_target: None,
                canonicalize: false,
            },
        )) as Arc<dyn LayoutStrategy>
    };
    // Independent arrays prevent a probe-populated statistics cache in one arm
    // from making the other arm pass accidentally.
    for (old_input, new_input) in primitive_probe_inputs()
        .into_iter()
        .zip(primitive_probe_inputs())
    {
        let expected = write_bytes(
            &old_input,
            strategy(original_probe(&session, &allowed)),
            &session,
            &runtime,
        );
        let actual = write_bytes(
            &new_input,
            strategy(measured_probe(
                &session,
                &allowed,
                IngestStageTimings::default(),
            )),
            &session,
            &runtime,
        );
        assert_eq!(
            actual,
            expected,
            "{:?}, {} rows",
            new_input.dtype(),
            new_input.len()
        );
        let file = session.open_options().open_buffer(actual).unwrap();
        round_trip(&new_input, &file, &runtime);
    }
}

#[test]
fn integer_probe_requires_an_exact_lower_bound_and_keeps_ineligible_samples() {
    use std::hash::{Hash, Hasher};

    // Even distinct keys can map to one bit. No collision may cause a skip.
    #[derive(PartialEq, Eq)]
    struct Colliding(u32);
    impl Hash for Colliding {
        fn hash<H: Hasher>(&self, state: &mut H) {
            0_u32.hash(state);
        }
    }

    let half = (0..4096).map(|n| n / 2).collect::<Vec<i32>>();
    assert!(!more_than_half_distinct(&half));
    assert!(!more_than_half_distinct(&[u8::MAX; 8192]));
    assert!(!more_than_half_distinct(&[9_i32; 63]));
    assert!(!more_than_half_distinct(&(0..8193_i32).collect::<Vec<_>>()));
    assert!(more_than_half_distinct(&(0..4096_i64).collect::<Vec<_>>()));
    assert!(!more_than_half_distinct(
        &(0..4096).map(Colliding).collect::<Vec<_>>()
    ));

    let nulls =
        PrimitiveArray::from_option_iter((0..4096).map(|n| (n != 10).then_some(n))).into_array();
    assert!(!excludes_numeric_dictionary(&nulls).unwrap());
    let floats = PrimitiveArray::new(
        (0..4096).map(f64::from).collect::<Vec<_>>(),
        Validity::NonNullable,
    )
    .into_array();
    assert!(!excludes_numeric_dictionary(&floats).unwrap());
    let array =
        PrimitiveArray::new((0..5000_i64).collect::<Vec<_>>(), Validity::AllValid).into_array();
    let slice = array.slice(321..4417).unwrap();
    assert!(excludes_numeric_dictionary(&slice).unwrap());
    let mixed = PrimitiveArray::new(
        (0..4096_i64)
            .chain(std::iter::repeat_n(7, 1024))
            .collect::<Vec<_>>(),
        Validity::NonNullable,
    )
    .into_array();
    assert!(!excludes_numeric_dictionary(&mixed.slice(4096..5120).unwrap()).unwrap());
    assert!(excludes_numeric_dictionary(&mixed.slice(1..4096).unwrap()).unwrap());
    let chunked = vortex::array::arrays::ChunkedArray::try_new(
        vec![slice.clone(), slice.clone()],
        slice.dtype().clone(),
    )
    .unwrap()
    .into_array();
    assert!(!excludes_numeric_dictionary(&chunked).unwrap());
}

#[test]
fn integer_probe_matches_provider_decisions_for_all_integer_widths_and_dictionaries() {
    let session = VortexSession::default();
    let candidate = default_layout_probe(&session);
    let original = BtrBlocksCompressor::from_session(&session);
    let mut ctx = session.create_execution_ctx();
    let mut samples = primitive_probe_inputs();
    macro_rules! add_width {
        ($t:ty) => {{
            let values = (0..=127).map(|n: $t| <$t>::MAX - n).collect::<Vec<_>>();
            samples.push(PrimitiveArray::new(values, Validity::NonNullable).into_array());
        }};
    }
    add_width!(u8);
    add_width!(i8);
    add_width!(u16);
    add_width!(i16);
    add_width!(u32);
    add_width!(i32);
    add_width!(u64);
    add_width!(i64);
    let low = PrimitiveArray::new(
        (0..4096)
            .map(|n| if n % 2 == 0 { i64::MIN } else { i64::MAX })
            .collect::<Vec<_>>(),
        Validity::NonNullable,
    )
    .into_array();
    let dictionary = restricted_compressor(&session, &HashSet::from([Dict.id()]))
        .compress(&low, &mut ctx)
        .unwrap();
    assert!(dictionary.is::<Dict>());
    assert!(!excludes_numeric_dictionary(&dictionary).unwrap());
    samples.extend([low, dictionary]);
    let mut bypassed = 0;
    for sample in samples {
        let skip = excludes_numeric_dictionary(&sample).unwrap();
        let expected = original.compress(&sample, &mut ctx).unwrap();
        let actual = candidate.compress_chunk(&sample, &mut ctx).unwrap();
        assert_eq!(actual.is::<Dict>(), expected.is::<Dict>());
        if skip {
            assert!(ArrayRef::ptr_eq(&actual, &sample));
            assert!(!expected.is::<Dict>());
            bypassed += 1;
        } else {
            assert_eq!(actual.encoding_id(), expected.encoding_id());
        }
    }
    assert!(bypassed >= 8);
}

#[test]
fn decimal_probe_preserves_provider_dictionary_choice_and_borrows_only_proven_values() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let session = VortexSession::default();
    let candidate = default_layout_probe(&session);
    let original = BtrBlocksCompressor::from_session(&session);
    let mut ctx = session.create_execution_ctx();
    let dtype = DecimalDType::new(15, 2);
    let high = DecimalArray::from_iter(-2048..2048_i64, dtype).into_array();
    let low = DecimalArray::from_iter((0..4096_i64).map(|n| n % 11), dtype).into_array();
    let sparse =
        DecimalArray::from_option_iter((0..4096_i64).map(|n| (n % 5 != 0).then_some(n)), dtype)
            .into_array();
    let wide = DecimalArray::from_iter(0..4096_i128, DecimalDType::new(30, 3)).into_array();
    let repeated_wide = DecimalArray::from_iter(
        (0..4096_i128).map(|n| (1_i128 << 76) + n % 11),
        DecimalDType::new(30, 3),
    )
    .into_array();
    let wide_shift = DecimalArray::from_iter(
        (0..4096_i128).map(|n| (1_i128 << 76) + n),
        DecimalDType::new(30, 3),
    )
    .into_array();
    for (sample, omitted) in [
        (high, true),
        (low, false),
        (sparse, false),
        (wide, true),
        (wide_shift, true),
        (repeated_wide, false),
    ] {
        assert_eq!(excludes_numeric_dictionary(&sample).unwrap(), omitted);
        let expected = original.compress(&sample, &mut ctx).unwrap();
        let actual = candidate.compress_chunk(&sample, &mut ctx).unwrap();
        assert_eq!(actual.is::<Dict>(), expected.is::<Dict>());
        if omitted {
            assert!(ArrayRef::ptr_eq(&sample, &actual));
            assert!(!expected.is::<Dict>());
        } else {
            assert_eq!(actual.encoding_id(), expected.encoding_id());
        }
    }
}

fn text_probe_inputs(len: usize) -> Vec<ArrayRef> {
    use vortex::array::arrays::VarBinViewArray;
    let word = |i: usize| format!("北京/long/common/prefix-{i:08}/{}λ", "ab-cde-".repeat(5));
    let sparse = |i: usize| (!i.is_multiple_of(3)).then(|| word(i % 27));
    vec![
        VarBinViewArray::from_iter_str((0..len).map(word)).into_array(),
        VarBinViewArray::from_iter_str((0..len).map(|i| word(i % 5))).into_array(),
        VarBinViewArray::from_iter_nullable_str((0..len).map(sparse)).into_array(),
        VarBinViewArray::from_iter_nullable_str((0..len).map(|_| None::<&str>)).into_array(),
        VarBinViewArray::from_iter_str(std::iter::repeat_n("fixed", len)).into_array(),
        VarBinViewArray::from_iter_bin((0..len).map(|i| {
            let mut bytes = word(i).into_bytes();
            bytes.extend([255, 0, 254]);
            bytes
        }))
        .into_array(),
        VarBinViewArray::from_iter_nullable_bin((0..len).map(|i| {
            (!i.is_multiple_of(4)).then(|| vec![255, u8::try_from(i % 12).unwrap(), 0, 253])
        }))
        .into_array(),
    ]
}

#[test]
fn layout_probe_retains_real_estimates_and_dictionary_children() {
    let session = VortexSession::default();
    let ordinary = BtrBlocksCompressor::from_session(&session);
    let probe = default_layout_probe(&session);
    let mut context = session.create_execution_ctx();
    let mut dictionaries = 0;
    let mut omitted = 0;
    for size in [17, 1024, 1025, 4096] {
        for column in text_probe_inputs(size + 2) {
            let column = column.slice(1..size + 1).unwrap();
            let expected = ordinary.compress(&column, &mut context).unwrap();
            let actual = probe.compress_chunk(&column, &mut context).unwrap();
            assert_eq!(actual.is::<Dict>(), expected.is::<Dict>());
            assert_eq!(actual.dtype(), expected.dtype());
            assert_eq!(actual.len(), expected.len());
            if expected.is::<Dict>() {
                dictionaries += 1;
                assert_eq!(actual.nbytes(), expected.nbytes());
                for i in 0..size {
                    assert_eq!(
                        actual.execute_scalar(i, &mut context).unwrap(),
                        column.execute_scalar(i, &mut context).unwrap()
                    );
                }
            } else if matches!(
                expected.encoding_id().as_ref(),
                "vortex.onpair" | "vortex.fsst"
            ) {
                assert!(
                    actual.is::<vortex::array::arrays::VarBinView>()
                        || actual.is::<vortex::array::arrays::VarBin>(),
                    "expected a discarded {} probe at {size} rows, found {}",
                    expected.encoding_id(),
                    actual.encoding_id(),
                );
                for i in 0..size {
                    assert_eq!(
                        actual.execute_scalar(i, &mut context).unwrap(),
                        column.execute_scalar(i, &mut context).unwrap()
                    );
                }
                omitted += 1;
            } else {
                assert_eq!(actual.encoding_id(), expected.encoding_id());
            }
        }
    }
    assert!(dictionaries > 0 && omitted > 0);
}

#[test]
fn layout_probe_preserves_default_text_and_binary_files() {
    use vortex::file::WriteStrategyBuilder;
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let writer = || WriteStrategyBuilder::from_session(&session).with_row_block_size(4096);
    for column in text_probe_inputs(8193) {
        let expected = write_bytes(&column, writer().build(), &session, &runtime);
        let modified = writer()
            .with_probe_compressor(default_layout_probe(&session))
            .build();
        let bytes = write_bytes(&column, modified, &session, &runtime);
        assert!(bytes == expected, "probe changed the stored representation");
        let file = session.open_options().open_buffer(bytes).unwrap();
        round_trip(&column, &file, &runtime);
    }
}

#[test]
fn integer_probe_preserves_the_default_writer_bytes_and_readback() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use vortex::file::WriteStrategyBuilder;
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    for domain in [2_u64, 2048, 4096, 8192] {
        let sample = || {
            PrimitiveArray::new(
                (0..8193_u64)
                    .map(|n| (n % domain).wrapping_mul(0x9e37_79b9_7f4a_7c15))
                    .collect::<Vec<_>>(),
                Validity::NonNullable,
            )
            .into_array()
        };
        let writer = || WriteStrategyBuilder::from_session(&session).with_row_block_size(4096);
        let expected = write_bytes(&sample(), writer().build(), &session, &runtime);
        let actual = sample();
        let bypassed = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&bypassed);
        let probe = default_layout_probe(&session);
        let tracing_probe = move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| {
            let output = probe.compress_chunk(chunk, ctx)?;
            if excludes_numeric_dictionary(chunk)? {
                assert!(ArrayRef::ptr_eq(chunk, &output));
                observed.store(true, Ordering::Relaxed);
            }
            Ok(output)
        };
        let bytes = write_bytes(
            &actual,
            writer().with_probe_compressor(tracing_probe).build(),
            &session,
            &runtime,
        );
        assert_eq!(bypassed.load(Ordering::Relaxed), domain > 2048);
        assert!(
            bytes == expected,
            "default writer bytes changed for domain {domain}"
        );
        let file = session.open_options().open_buffer(bytes).unwrap();
        round_trip(&actual, &file, &runtime);
    }
}

fn round_trip(array: &ArrayRef, file: &vortex::file::VortexFile, runtime: &CurrentThreadRuntime) {
    let mut ctx = file.session().create_execution_ctx();
    let mut offset = 0;
    for actual in file
        .scan()
        .unwrap()
        .with_ordered(true)
        .into_array_iter(runtime)
        .unwrap()
    {
        let actual = actual.unwrap();
        assert_eq!(actual.dtype(), array.dtype());
        for row in 0..actual.len() {
            assert_eq!(
                actual.execute_scalar(row, &mut ctx).unwrap(),
                array.execute_scalar(offset + row, &mut ctx).unwrap()
            );
        }
        offset += actual.len();
    }
    assert_eq!(offset, array.len());
}

#[test]
fn pinned_dictionary_probe_discards_a_non_dict_result_but_storage_adapter_retains_it() {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let probe_encodings =
        vortex::session::VortexSession::empty().enabled_component_ids(ComponentKind::Array);
    assert_eq!(probe_encodings, [] as [vortex::session::registry::Id; 0]);
    assert!(
        session
            .enabled_component_ids(ComponentKind::Array)
            .contains(&Constant.id())
    );
    let array = PrimitiveArray::new(vec![73_i64; 4096], Validity::NonNullable).into_array();
    let compressor = NumericCompressor::new(IngestStageTimings::default(), &session);
    let compressed = compressor
        .compress_chunk(&array, &mut session.create_execution_ctx())
        .unwrap();
    assert!(compressed.is::<Constant>(), "{}", compressed.encoding_id());
    for candidate in [false, true] {
        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let fallback: Arc<dyn LayoutStrategy> = if candidate {
            Arc::new(NumericDataStrategy::with_concurrency(
                Arc::clone(&flat),
                1,
                IngestStageTimings::default(),
                &session,
            ))
        } else {
            Arc::clone(&flat)
        };
        let strategy = DictStrategy::new(
            Arc::clone(&flat),
            flat,
            fallback,
            DictLayoutOptions::default(),
            original_probe(&session, &probe_encodings.iter().copied().collect()),
        );
        let file = write(&array, Arc::new(strategy), &session, &runtime);
        round_trip(&array, &file, &runtime);
        let evidence = runtime
            .block_on(inspect_physical_encodings(
                &file,
                PhysicalEncodingInspectionLimits::default(),
            ))
            .unwrap();
        let actual = evidence["flat_references"][0]["stored_array_nodes"][0]["encoding_id"]
            .as_str()
            .unwrap();
        assert_eq!(
            actual,
            if candidate {
                compressed.encoding_id()
            } else {
                array.encoding_id()
            }
            .to_string()
        );
    }
}

#[test]
fn post_coalescing_numeric_codec_preserves_exact_nulls_extrema_and_admitted_encodings() {
    let session = VortexSession::default();
    let timings = IngestStageTimings::default();
    let codec = NumericCompressor::new(timings.clone(), &session);
    let inputs = [
        PrimitiveArray::from_option_iter([
            Some(i64::MIN),
            None,
            Some(i64::MAX),
            Some(9_007_199_254_740_993),
        ])
        .into_array(),
        PrimitiveArray::from_option_iter([
            Some(0_u64),
            Some(u64::MAX),
            None,
            Some(9_007_199_254_740_993),
        ])
        .into_array(),
        PrimitiveArray::from_option_iter([Some(f64::MIN), None, Some(f64::MAX), Some(-0.5)])
            .into_array(),
        PrimitiveArray::from_option_iter([Some(f32::MIN), None, Some(f32::MAX), Some(0.25)])
            .into_array(),
        PrimitiveArray::from_option_iter([None::<i64>; 16]).into_array(),
        PrimitiveArray::new(Vec::<u64>::new(), Validity::NonNullable).into_array(),
        PrimitiveArray::new((0_i64..8192).collect::<Vec<_>>(), Validity::NonNullable).into_array(),
        PrimitiveArray::new(
            (0..8192)
                .map(|index| {
                    if index % 3 == 0 {
                        1.234_567_f64
                    } else {
                        7.891_011
                    }
                })
                .collect::<Vec<_>>(),
            Validity::NonNullable,
        )
        .into_array(),
    ];
    let mut ctx = session.create_execution_ctx();
    for input in inputs {
        let output = codec.compress_chunk(&input, &mut ctx).unwrap();
        assert_eq!(output.len(), input.len());
        assert_eq!(output.dtype(), input.dtype());
        assert!(
            !output
                .depth_first_traversal()
                .any(|node| node.is::<vortex::array::arrays::Dict>())
        );
        for row in 0..input.len() {
            assert_eq!(
                input.execute_scalar(row, &mut ctx).unwrap(),
                output.execute_scalar(row, &mut ctx).unwrap()
            );
        }
        if !output.is::<Primitive>() {
            let preserved = codec.compress_chunk(&output, &mut ctx).unwrap();
            assert!(ArrayRef::ptr_eq(&preserved, &output));
        }
    }
    let fields = timings
        .snapshot()
        .evidence_fields()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(fields["vortex_ingest_numeric_compress_calls"], "8");
    assert!(
        fields["vortex_ingest_numeric_preserve_calls"]
            .parse::<u64>()
            .unwrap()
            > 0
    );
    assert_eq!(fields["vortex_ingest_numeric_probe_calls"], "0");
}

#[test]
fn numeric_preservation_checks_actual_wire_form_for_versioned_encodings() {
    use vortex::encodings::fastlanes::BitPackedData;

    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let codec = NumericCompressor::new(IngestStageTimings::default(), &session);
    let input = PrimitiveArray::from_iter(
        (0..2048u32).map(|row| if row < 1024 { row % 8 } else { row % 16 }),
    )
    .into_array();
    let global = BitPackedData::encode(&input, 4, &mut ctx)
        .unwrap()
        .into_array();
    let blocked = BitPackedData::encode_blocked(&input, &[3, 4], &mut ctx)
        .unwrap()
        .into_array();
    assert_eq!(global.encoding_id(), blocked.encoding_id());
    let global_wire = session
        .array_serialize(&global)
        .unwrap()
        .unwrap()
        .serialized_id;
    let blocked_wire = session
        .array_serialize(&blocked)
        .unwrap()
        .unwrap()
        .serialized_id;
    assert_ne!(global_wire, blocked_wire);
    assert!(codec.allowed.contains(&global_wire));
    assert!(!codec.allowed.contains(&blocked_wire));
    assert!(ArrayRef::ptr_eq(
        &global,
        &codec.compress_chunk(&global, &mut ctx).unwrap()
    ));
    let rewritten = codec.compress_chunk(&blocked, &mut ctx).unwrap();
    assert!(!ArrayRef::ptr_eq(&blocked, &rewritten));
    assert!(codec.can_preserve(&rewritten, &session).unwrap() || rewritten.is::<Primitive>());
    let decoded = rewritten.execute::<PrimitiveArray>(&mut ctx).unwrap();
    assert_eq!(
        decoded.as_slice::<u32>(),
        input.as_::<Primitive>().as_slice::<u32>()
    );
}

#[test]
#[allow(clippy::too_many_lines)] // Persisted encoding, attribution and limits share one file fixture.
fn fast_load_table_persists_numeric_encoding_after_coalescing_and_attributes_real_fields() {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let rows = 8192;
    let array = StructArray::try_new(
        FieldNames::from(["renamed_constant", "renamed_sequence", "renamed_text"]),
        vec![
            PrimitiveArray::new(vec![i64::MAX; rows], Validity::NonNullable).into_array(),
            PrimitiveArray::new(
                (0_u64..rows as u64).collect::<Vec<_>>(),
                Validity::NonNullable,
            )
            .into_array(),
            VarBinArray::from_iter_nonnull(
                (0..rows).map(|index| format!("λ{index:05}")),
                DType::Utf8(vortex::array::dtype::Nullability::NonNullable),
            )
            .into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let timings = super::super::VortexWriterStageTiming::default();
    let strategy = super::super::large_source_fast_load_vortex_write_strategy(
        1024,
        1 << 20,
        1,
        &timings,
        &session,
    );
    let file = write(&array, strategy, &session, &runtime);
    round_trip(&array, &file, &runtime);
    let inventory = runtime
        .block_on(inspect_physical_encodings(
            &file,
            PhysicalEncodingInspectionLimits::default(),
        ))
        .unwrap();
    let columns = inventory["columns"].as_array().unwrap();
    let column = |name| {
        columns
            .iter()
            .find(|value| {
                value["column_path"] == serde_json::json!([name])
                    && value["auxiliary_path"] == serde_json::json!([])
            })
            .unwrap()
    };
    let constant = column("renamed_constant")["encoding_ids"]
        .as_array()
        .unwrap();
    assert!(
        constant
            .iter()
            .any(|id| id.as_str().unwrap().contains("constant")),
        "{inventory}"
    );
    assert!(
        !constant
            .iter()
            .any(|id| id.as_str().unwrap().contains("varbin"))
    );
    assert!(
        column("renamed_text")["encoding_ids"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str().unwrap().contains("varbin"))
    );
    assert!(
        inventory["flat_references"]
            .as_array()
            .unwrap()
            .iter()
            .any(|leaf| !leaf["auxiliary_path"].as_array().unwrap().is_empty())
    );
    let fields = timings
        .stages
        .snapshot()
        .evidence_fields()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    assert!(
        fields["vortex_ingest_numeric_compress_rows"]
            .parse::<u64>()
            .unwrap()
            >= (rows * 2) as u64
    );
    assert_eq!(fields["vortex_ingest_numeric_probe_calls"], "0");
    assert_eq!(fields["vortex_ingest_text_zstd_calls"], "0");
    for limits in [
        PhysicalEncodingInspectionLimits {
            max_segment_bytes: 0,
            ..Default::default()
        },
        PhysicalEncodingInspectionLimits {
            max_layout_nodes: 1,
            ..Default::default()
        },
        PhysicalEncodingInspectionLimits {
            max_array_nodes: 0,
            ..Default::default()
        },
    ] {
        assert!(
            runtime
                .block_on(inspect_physical_encodings(&file, limits))
                .is_err()
        );
    }
}

use std::collections::BTreeMap;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[test]
#[allow(clippy::too_many_lines)] // One persisted fixture exercises all admitted consumer boundaries.
fn encoded_numeric_file_serves_exact_public_projection_filter_count_and_sort() {
    use crate::{
        VortexAggregateOrderExpr, VortexSortRowsRequest,
        local_primitives::{
            VortexLocalPrimitiveExecutionPolicy, VortexLocalPrimitiveExecutionStatus,
            collect::{prepare_count_in_session, prepare_rows_in_session},
            execute_vortex_local_primitive_with_policy,
        },
        query_primitive::VortexQueryPrimitiveRequest,
        resident_session::ResidentVortexSession,
    };
    use shardloom_core::{ColumnRef, ComparisonOp, DatasetUri, PredicateExpr, StatValue};
    use shardloom_plan::ProjectionRequest;
    struct Temporary(std::path::PathBuf);
    impl Drop for Temporary {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let path = Temporary(std::env::temp_dir().join(format!(
            "shardloom-numeric-consumers-{}-{}.vortex",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )));
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let array = StructArray::try_new(
        FieldNames::from(["renamed_key", "signed", "unsigned", "metric", "constant"]),
        vec![
            PrimitiveArray::new(vec![-2_i64, 5, 5, 0, i64::MAX], Validity::NonNullable)
                .into_array(),
            PrimitiveArray::from_option_iter([
                Some(i64::MIN),
                None,
                Some(i64::MAX),
                Some(9_007_199_254_740_993),
                Some(-1),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(u64::MAX),
                Some(0),
                None,
                Some(9_007_199_254_740_993),
                Some(3),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(-0.5_f64),
                Some(0.25),
                None,
                Some(1.5),
                Some(-2.0),
            ])
            .into_array(),
            PrimitiveArray::new(vec![42_i64; 5], Validity::NonNullable).into_array(),
        ],
        5,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let timing = super::super::VortexWriterStageTiming::default();
    let strategy = super::super::large_source_fast_load_vortex_write_strategy(
        2,
        1 << 20,
        1,
        &timing,
        &session,
    );
    let mut output = std::fs::File::create(&path.0).unwrap();
    session
        .write_options()
        .with_strategy(strategy)
        .blocking(&runtime)
        .write(&mut output, array.to_array_iterator())
        .unwrap();
    drop(output);
    let uri = DatasetUri::new(path.0.display().to_string()).unwrap();
    let resident = ResidentVortexSession::new(32 << 20, 2).unwrap();
    assert_eq!(
        prepare_count_in_session(
            &VortexQueryPrimitiveRequest::count_all(uri.clone()),
            &resident
        )
        .unwrap()
        .execute()
        .unwrap(),
        5
    );
    let expected = serde_json::json!([
        {"renamed_key": -2, "signed": i64::MIN, "unsigned": u64::MAX, "metric": -0.5, "constant": 42},
        {"renamed_key": 5, "signed": null, "unsigned": 0, "metric": 0.25, "constant": 42},
        {"renamed_key": 5, "signed": i64::MAX, "unsigned": null, "metric": null, "constant": 42},
        {"renamed_key": 0, "signed": 9_007_199_254_740_993_i64, "unsigned": 9_007_199_254_740_993_u64, "metric": 1.5, "constant": 42},
        {"renamed_key": i64::MAX, "signed": -1, "unsigned": 3, "metric": -2.0, "constant": 42},
    ]);
    let projection = prepare_rows_in_session(
        &VortexQueryPrimitiveRequest::project(uri.clone(), ProjectionRequest::All),
        &resident,
    )
    .unwrap();
    for _ in 0..3 {
        let result = projection.execute().unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
            expected
        );
    }
    let filter = VortexQueryPrimitiveRequest::filter_and_project(
        uri.clone(),
        PredicateExpr::Compare {
            column: ColumnRef::new("renamed_key").unwrap(),
            op: ComparisonOp::GtEq,
            value: StatValue::Int64(5),
        },
        ProjectionRequest::All,
    )
    .with_source_order_limit(2);
    let filtered = prepare_rows_in_session(&filter, &resident)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(filtered.values_json.value()).unwrap(),
        serde_json::json!([expected[1], expected[2]])
    );
    let sort = VortexQueryPrimitiveRequest::sort_rows(
        uri,
        ProjectionRequest::All,
        None,
        VortexSortRowsRequest::new(vec![VortexAggregateOrderExpr::new("renamed_key", true)]),
        3,
    );
    let sorted = execute_vortex_local_primitive_with_policy(
        &sort,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    assert_eq!(sorted.status, VortexLocalPrimitiveExecutionStatus::Executed);
    assert!(!sorted.fallback_execution_allowed);
    let actual = sorted
        .result_summary
        .as_ref()
        .unwrap()
        .split_once(" values=")
        .unwrap()
        .1;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(actual).unwrap()["values"],
        serde_json::json!([expected[4], expected[1], expected[2]])
    );
}

#[test]
fn numeric_data_strategy_with_concurrency_preserves_roundtrip_values() {
    use vortex::layout::layouts::{
        chunked::writer::ChunkedLayoutStrategy, flat::writer::FlatLayoutStrategy,
    };
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
    let strategy = NumericDataStrategy::with_concurrency(
        ChunkedLayoutStrategy::new(flat),
        2,
        IngestStageTimings::default(),
        &session,
    );
    let array = PrimitiveArray::new(vec![11_i64, -22, 33, 44], Validity::NonNullable).into_array();
    let file = write(&array, Arc::new(strategy), &session, &runtime);
    round_trip(&array, &file, &runtime);
}

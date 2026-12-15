//! Complete triple keys must survive chunk boundaries and worker failures.

use super::{
    GroupedAggregateStates, VortexLocalPrimitiveExecutionPolicy,
    aggregate_count_workers::CountWorkers, shardloom_extract_minute_derived_column,
};
use crate::{
    VortexAggregateExpression, VortexAggregateOrderExpr, VortexAggregateSpillPolicy,
    VortexSimpleAggregateMeasure, VortexSimpleAggregateRequest,
};
use shardloom_core::ColumnRef;
use shardloom_exec::live_memory::LiveMemoryPool;
use std::sync::Arc;
use vortex::{
    VortexSessionDefault as _,
    array::{
        ArrayRef, IntoArray as _,
        arrays::{DictArray, PrimitiveArray, StructArray, VarBinViewArray},
        dtype::FieldNames,
        memory::HostMemorySessionExt as _,
        validity::Validity,
    },
    session::VortexSession,
};

fn columns(prepared: bool) -> Vec<String> {
    vec![
        "subject_code".into(),
        "phrase_label".into(),
        if prepared {
            shardloom_extract_minute_derived_column("event_seconds")
        } else {
            "event_seconds".into()
        },
    ]
}

fn assert_nullable_prepared_key_dispatch(chunk_dtype: &vortex::array::dtype::DType) {
    use super::aggregate_count_workers::restore_provider_drivers;
    use crate::VortexQueryPrimitiveRequest;
    use shardloom_core::DatasetUri;

    // TripleWorkers still declines nullable prepared keys; GeneralGroupWorkers
    // admits them on multi-core envelopes while 1-core and non-struct schemas
    // restore provider lanes.
    let prepared_query = VortexQueryPrimitiveRequest::simple_aggregate(
        DatasetUri::new("renamed.vortex").unwrap(),
        request(true),
    )
    .with_source_order_limit(2);
    let single_core = crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
        .expect("explicit fixture allocation");
    let multi_core = crate::VortexLocalPrimitiveResourceEnvelope::new(4, 4)
        .expect("explicit fixture allocation");
    let lowering =
        super::aggregate_lowering::AggregateLowering::new(&prepared_query, chunk_dtype, multi_core)
            .unwrap();
    let states = lowering
        .worker_states(prepared_query.source_order_limit, multi_core, false)
        .unwrap();
    assert!(!super::triple_count_workers::schema_admitted(
        &states,
        chunk_dtype,
        &lowering.plan.projected_columns,
    ));
    assert!(restore_provider_drivers(
        &prepared_query,
        chunk_dtype,
        single_core,
    ));
    assert!(!restore_provider_drivers(
        &prepared_query,
        chunk_dtype,
        multi_core,
    ));
    assert!(restore_provider_drivers(
        &prepared_query,
        &vortex::array::dtype::DType::Primitive(
            vortex::array::dtype::PType::U64,
            vortex::array::dtype::Nullability::NonNullable,
        ),
        multi_core,
    ));
}

#[test]
fn triple_lowering_preserves_nonnullable_raw_minutes_when_prepared_dtype_is_nullable() {
    use super::{
        aggregate_count_workers::restore_provider_drivers, aggregate_lowering::AggregateLowering,
    };
    use crate::VortexQueryPrimitiveRequest;
    use shardloom_core::{ComparisonOp, DatasetUri, PredicateExpr, StatValue};
    let aggregate = request(false);
    let query = VortexQueryPrimitiveRequest::simple_aggregate(
        DatasetUri::new("renamed.vortex").unwrap(),
        aggregate.clone(),
    )
    .with_source_order_limit(2);
    let mut names = columns(false);
    let hidden = shardloom_extract_minute_derived_column("event_seconds");
    names.push(hidden.clone());
    // A nullable physical field is not a nonnull proof, even when a source
    // expression is total. The raw source remains the semantic authority.
    let chunk = StructArray::try_new(
        names.into_iter().collect::<FieldNames>(),
        vec![
            integers(&[7, 7]),
            dictionary(&[0, 0], &["x"]),
            integers(&[-1, 61]),
            PrimitiveArray::new(vec![0_u8, 0], Validity::AllInvalid).into_array(),
        ],
        2,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let lowering = AggregateLowering::new(
        &query,
        chunk.dtype(),
        crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    assert_eq!(
        lowering.plan.embedded_derived_column_rewrites,
        [] as [String; 0]
    );
    assert_eq!(
        lowering.aggregate.group_expressions[0].function,
        "extract_minute"
    );
    assert!(!restore_provider_drivers(
        &query,
        chunk.dtype(),
        crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
            .expect("explicit fixture allocation")
    ));
    let expected = serial_values(&aggregate, std::slice::from_ref(&chunk), false, 2);
    assert_eq!(
        worker_values(
            &lowering.aggregate,
            std::slice::from_ref(&chunk),
            false,
            2,
            3
        ),
        expected
    );

    assert_nullable_prepared_key_dispatch(chunk.dtype());

    // The shortcut must not bypass existing predicate rewrites.
    let mut filtered = query;
    filtered.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("subject_code").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::Int64(0),
    });
    assert!(!super::triple_count_workers::preserve_raw_minute_input(
        &filtered,
        chunk.dtype(),
        crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
            .expect("explicit fixture allocation")
    ));
    assert_eq!(
        AggregateLowering::new(
            &filtered,
            chunk.dtype(),
            crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
                .expect("explicit fixture allocation")
        )
        .unwrap()
        .plan
        .embedded_derived_column_rewrites,
        vec![hidden]
    );
}

fn request(prepared: bool) -> VortexSimpleAggregateRequest {
    let columns = columns(prepared);
    let mut request = VortexSimpleAggregateRequest::grouped(
        columns[..if prepared { 3 } else { 2 }]
            .iter()
            .map(|name| ColumnRef::new(name).unwrap())
            .collect(),
        vec![VortexSimpleAggregateMeasure::new(
            "count",
            None,
            "frequency".into(),
        )],
    )
    .with_order_by(vec![VortexAggregateOrderExpr::new("frequency", true)]);
    if !prepared {
        request = request.with_group_expressions(vec![VortexAggregateExpression::new(
            "minute_slot".into(),
            ColumnRef::new("event_seconds").unwrap(),
            "extract_minute",
        )]);
    }
    request
}

fn integers(values: &[i64]) -> ArrayRef {
    PrimitiveArray::new(values.to_vec(), Validity::NonNullable).into_array()
}

fn dictionary(codes: &[u8], values: &[&str]) -> ArrayRef {
    DictArray::try_new(
        PrimitiveArray::new(codes.to_vec(), Validity::NonNullable).into_array(),
        VarBinViewArray::from_iter_str(values.iter().copied()).into_array(),
    )
    .unwrap()
    .into_array()
}

fn chunk(prepared: bool, numbers: ArrayRef, text: ArrayRef, minutes: ArrayRef) -> ArrayRef {
    let rows = numbers.len();
    StructArray::try_new(
        columns(prepared).into_iter().collect::<FieldNames>(),
        vec![numbers, text, minutes],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn values(states: &GroupedAggregateStates<'_>, limit: usize) -> serde_json::Value {
    let (_, summary) = states.result_row_count_and_summary(Some(limit)).unwrap();
    serde_json::from_str::<serde_json::Value>(&summary).unwrap()["values"].clone()
}

fn serial_values(
    request: &VortexSimpleAggregateRequest,
    chunks: &[ArrayRef],
    prepared: bool,
    limit: usize,
) -> serde_json::Value {
    let columns = columns(prepared);
    let mut states =
        GroupedAggregateStates::new(request, Some(limit), &columns, false, false).unwrap();
    for chunk in chunks {
        assert!(
            states
                .update_compact_direct_from_chunk(chunk, &columns, None)
                .unwrap()
        );
    }
    values(&states, limit)
}

fn worker_values(
    request: &VortexSimpleAggregateRequest,
    chunks: &[ArrayRef],
    prepared: bool,
    limit: usize,
    parallelism: usize,
) -> serde_json::Value {
    worker_values_with_routing_buffers(request, chunks, prepared, limit, parallelism, 2)
}

fn worker_values_with_routing_buffers(
    request: &VortexSimpleAggregateRequest,
    chunks: &[ArrayRef],
    prepared: bool,
    limit: usize,
    parallelism: usize,
    routing_buffers: usize,
) -> serde_json::Value {
    let columns = columns(prepared);
    let mut states =
        GroupedAggregateStates::new(request, Some(limit), &columns, false, false).unwrap();
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let session = VortexSession::default().with_host_allocator(Arc::new(
        crate::owned_buffers::ReservedHostAllocator::new(memory.clone()),
    ));
    let mut workers = CountWorkers::admit(
        &states,
        chunks[0].dtype(),
        &columns,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
        &session,
        &memory,
        None,
    )
    .unwrap()
    .expect("complete triple-key workers admitted");
    assert!(matches!(&workers, CountWorkers::Triple(_)));
    for chunk in chunks {
        workers.before_next(&mut states).unwrap();
        assert!(workers.submit(chunk, &mut states).unwrap());
    }
    workers.finish(&mut states).unwrap();
    let (_, mut summary) = states.result_row_count_and_summary(Some(limit)).unwrap();
    workers.annotate_summary(&mut summary).unwrap();
    let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
    let result = summary["values"].clone();
    assert_eq!(
        summary["aggregate_workers_family"],
        "complete_numeric_minute_string_partitions"
    );
    assert_eq!(
        summary["aggregate_workers_submitted_chunks"],
        summary["aggregate_workers_joined_chunks"]
    );
    assert_eq!(
        summary["aggregate_workers_triple_rows"],
        chunks.iter().map(|chunk| chunk.len() as u64).sum::<u64>()
    );
    let largest_chunk = chunks.iter().map(ArrayRef::len).max().unwrap();
    let key_bytes =
        largest_chunk * size_of::<super::AggregateNumericMinuteStringKey>() * routing_buffers;
    assert!(
        summary["aggregate_workers_triple_buffer_peak_bytes"]
            .as_u64()
            .unwrap()
            <= u64::try_from(key_bytes + 4096).unwrap(),
        "routing must retain at most {routing_buffers} complete-key buffers plus fixed partition metadata"
    );
    assert!(memory.snapshot().peak_reserved_bytes > 0);
    assert!(memory.snapshot().peak_reserved_bytes <= memory.snapshot().limit_bytes);
    drop((workers, states, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    result
}

#[test]
fn triple_workers_route_large_raw_and_prepared_chunks_with_one_key_buffer() {
    for prepared in [false, true] {
        let chunks = [4099_usize, 4094]
            .into_iter()
            .enumerate()
            .map(|(ordinal, rows)| {
                let offset = ordinal * 4099;
                let indices = offset..offset + rows;
                let numbers = indices
                    .clone()
                    .map(|index| i64::try_from(index % 127).unwrap() - 63)
                    .collect::<Vec<_>>();
                let codes = indices
                    .clone()
                    .map(|index| u8::try_from(index % 5).unwrap())
                    .collect::<Vec<_>>();
                let minutes = indices
                    .map(|index| {
                        let minute = i64::try_from(index % 60).unwrap();
                        if prepared { minute } else { minute * 60 }
                    })
                    .collect::<Vec<_>>();
                chunk(
                    prepared,
                    integers(&numbers),
                    dictionary(&codes, &["", "東京", "same-prefix-a", "same-prefix-b", "λ"]),
                    integers(&minutes),
                )
            })
            .collect::<Vec<_>>();
        let request = request(prepared);
        let expected = serial_values(&request, &chunks, prepared, 8193);
        for parallelism in [1, 4] {
            assert_eq!(
                worker_values_with_routing_buffers(
                    &request,
                    &chunks,
                    prepared,
                    8193,
                    parallelism,
                    1,
                ),
                expected
            );
        }
    }
}

#[test]
fn triple_workers_keep_transferred_inputs_alive_until_delayed_routing_and_release_on_cancel() {
    use super::triple_count_workers::ROUTING_START_TEST_HOOK;
    use std::{sync::mpsc, time::Duration};

    // This handshake specifically exercises deferred worker ownership. On one
    // CPU submit executes inline, so the caller cannot release its own wait.
    // The adjacent correctness tests exercise that inline path explicitly.
    if shardloom_exec::compute_pool::bounded_cpu_parallelism(3) < 2 {
        return;
    }

    for cancel in [false, true] {
        let columns = columns(false);
        let request = request(false);
        let source = chunk(
            false,
            PrimitiveArray::new(vec![-7_i16, -7, 11, 11], Validity::NonNullable).into_array(),
            VarBinViewArray::from_iter_str([
                "long-native-東京\0phrase",
                "long-native-東京\0phrase",
                "other-native-λ-phrase",
                "other-native-λ-phrase",
            ])
            .into_array(),
            integers(&[-1, -1, 61, 61]),
        );
        let expected = serial_values(&request, std::slice::from_ref(&source), false, 2);
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let session = VortexSession::default();
        let mut states =
            GroupedAggregateStates::new(&request, Some(2), &columns, false, false).unwrap();
        let mut workers = CountWorkers::admit(
            &states,
            source.dtype(),
            &columns,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(3, 4).unwrap(),
            &session,
            &memory,
            None,
        )
        .unwrap()
        .unwrap();
        let before = memory.snapshot().reserved_bytes;
        let (started, wait_started) = mpsc::channel();
        let (release, wait_release) = mpsc::channel();
        ROUTING_START_TEST_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |_| {
                started.send(()).unwrap();
                wait_release.recv_timeout(Duration::from_secs(10)).unwrap();
            }));
        });
        assert!(workers.submit(&source, &mut states).unwrap());
        wait_started.recv_timeout(Duration::from_secs(10)).unwrap();
        let CountWorkers::Triple(triple) = &workers else {
            panic!("triple workers required");
        };
        assert!(!triple.has_committed_groups());
        assert!(memory.snapshot().reserved_bytes > before);
        drop(source);
        if cancel {
            triple.cancel_for_test();
        }
        release.send(()).unwrap();
        if cancel {
            assert!(workers.finish(&mut states).is_err());
            assert!(states.numeric_minute_string_count_groups.is_none());
        } else {
            workers.finish(&mut states).unwrap();
            assert_eq!(values(&states, 2), expected);
            let (_, mut summary) = states.result_row_count_and_summary(Some(2)).unwrap();
            workers.annotate_summary(&mut summary).unwrap();
            let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
            assert_eq!(summary["aggregate_workers_triple_worker_routed_chunks"], 1);
            assert!(
                summary["aggregate_workers_triple_retained_input_peak_bytes"]
                    .as_u64()
                    .unwrap()
                    > 0
            );
        }
        drop((workers, states, session));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn triple_workers_share_one_native_owner_between_integer_and_minute_roles() {
    let columns = vec!["event_seconds".to_owned(), "phrase_label".to_owned()];
    let request = VortexSimpleAggregateRequest::grouped(
        columns
            .iter()
            .map(|name| ColumnRef::new(name).unwrap())
            .collect(),
        vec![VortexSimpleAggregateMeasure::new(
            "count",
            None,
            "frequency".into(),
        )],
    )
    .with_group_expressions(vec![VortexAggregateExpression::new(
        "minute_slot".into(),
        ColumnRef::new("event_seconds").unwrap(),
        "extract_minute",
    )])
    .with_order_by(vec![VortexAggregateOrderExpr::new("frequency", true)]);
    for kind in 0..3 {
        for parallelism in [1, 3] {
            let numeric = match kind {
                0 => PrimitiveArray::new(vec![-1_i16, -1, 61, 61], Validity::NonNullable)
                    .into_array(),
                1 => integers(&[i64::MIN, i64::MIN, i64::MAX, i64::MAX]),
                _ => PrimitiveArray::new(vec![0_u64, 0, u64::MAX, u64::MAX], Validity::NonNullable)
                    .into_array(),
            };
            let source = StructArray::try_new(
                columns.clone().into_iter().collect::<FieldNames>(),
                vec![
                    numeric,
                    dictionary(&[0, 0, 1, 1], &["東京", "other\0phrase"]),
                ],
                4,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let mut reference =
                GroupedAggregateStates::new(&request, Some(2), &columns, false, false).unwrap();
            assert!(
                reference
                    .update_compact_direct_from_chunk(&source, &columns, None)
                    .unwrap()
            );
            let expected = values(&reference, 2);
            drop(reference);
            let memory = LiveMemoryPool::new(4 << 20).unwrap();
            let session = VortexSession::default();
            let mut states =
                GroupedAggregateStates::new(&request, Some(2), &columns, false, false).unwrap();
            let mut workers = CountWorkers::admit(
                &states,
                source.dtype(),
                &columns,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
                &session,
                &memory,
                None,
            )
            .unwrap()
            .expect("same-source triple roles remain admitted");
            assert!(matches!(&workers, CountWorkers::Triple(_)));
            assert!(workers.submit(&source, &mut states).unwrap());
            drop(source);
            workers.finish(&mut states).unwrap();
            assert_eq!(values(&states, 2), expected);
            let (_, mut summary) = states.result_row_count_and_summary(Some(2)).unwrap();
            workers.annotate_summary(&mut summary).unwrap();
            let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
            assert_eq!(summary["aggregate_workers_triple_worker_routed_chunks"], 1);
            drop((workers, states, session));
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn triple_workers_keep_exact_general_keys_without_typed_slices() {
    use vortex::array::arrays::ConstantArray;

    for prepared in [false, true] {
        let minute = if prepared { 59_i64 } else { -1_i64 };
        let chunks = [
            chunk(
                prepared,
                ConstantArray::new(7_i64, 65).into_array(),
                dictionary(&[0_u8; 65], &["東京"]),
                integers(&[minute; 65]),
            ),
            chunk(
                prepared,
                integers(&[7_i64; 65]),
                dictionary(&[0_u8; 65], &["東京"]),
                ConstantArray::new(minute, 65).into_array(),
            ),
            chunk(
                prepared,
                integers(&[7_i64; 65]),
                ConstantArray::new("東京", 65).into_array(),
                integers(&[minute; 65]),
            ),
        ];
        let request = request(prepared);
        let expected = serial_values(&request, &chunks, prepared, 8);
        assert_eq!(expected[0]["frequency"], 195);
        for parallelism in [1, 4] {
            assert_eq!(
                worker_values(&request, &chunks, prepared, 8, parallelism),
                expected
            );
        }
    }
}

#[test]
fn triple_workers_reconcile_changed_dictionary_domains_and_cross_chunk_keys() {
    let chunks = [
        chunk(
            false,
            integers(&[7, 7, -2, 7]),
            dictionary(&[0, 1, 2, 3], &["same", "東京", "", "same", "unused"]),
            integers(&[60, 60, -1, 61]),
        ),
        chunk(
            false,
            integers(&[-2, 7, 7, 7]),
            dictionary(&[2, 1, 0, 1], &["東京", "same", "", "unused"]),
            integers(&[-60, 62, 61, 63]),
        ),
    ];
    let request = request(false);
    let expected = serial_values(&request, &chunks, false, 8);
    assert_eq!(
        expected,
        serde_json::json!([
            {"subject_code":7,"phrase_label":"same","minute_slot":1,"frequency":4},
            {"subject_code":-2,"phrase_label":"","minute_slot":59,"frequency":2},
            {"subject_code":7,"phrase_label":"東京","minute_slot":1,"frequency":2}
        ])
    );
    for parallelism in [1, 3] {
        assert_eq!(
            worker_values(&request, &chunks, false, 8, parallelism),
            expected
        );
    }
}

#[test]
fn triple_workers_retain_a_global_winner_absent_from_every_chunk_top_one() {
    let chunks = (0_i64..3)
        .map(|local| {
            chunk(
                false,
                integers(&[vec![local; 6], vec![99; 5]].concat()),
                dictionary(
                    &[vec![u8::from(local != 1); 6], vec![u8::from(local == 1); 5]].concat(),
                    if local == 1 {
                        &["local", "shared"]
                    } else {
                        &["shared", "local"]
                    },
                ),
                integers(&[60; 11]),
            )
        })
        .collect::<Vec<_>>();
    let request = request(false);
    for chunk in &chunks {
        let local = serial_values(&request, std::slice::from_ref(chunk), false, 1);
        assert_eq!(local[0]["frequency"], 6);
        assert_eq!(local[0]["phrase_label"], "local");
    }
    let expected = serial_values(&request, &chunks, false, 1);
    assert_eq!(expected[0]["subject_code"], 99);
    assert_eq!(expected[0]["frequency"], 15);
    assert_eq!(worker_values(&request, &chunks, false, 1, 3), expected);
}

#[test]
fn triple_workers_preserve_signed_extrema_and_negative_raw_timestamp_minutes() {
    let chunks = [chunk(
        false,
        integers(&[i64::MIN, i64::MAX, i64::MIN, i64::MAX, 0]),
        dictionary(&[0, 0, 0, 0, 1], &["edge", "origin"]),
        integers(&[-1, -3601, -60, -3660, -3600]),
    )];
    let request = request(false);
    let expected = serial_values(&request, &chunks, false, 3);
    assert_eq!(
        expected,
        serde_json::json!([
            {"subject_code":i64::MIN,"phrase_label":"edge","minute_slot":59,"frequency":2},
            {"subject_code":i64::MAX,"phrase_label":"edge","minute_slot":59,"frequency":2},
            {"subject_code":0,"phrase_label":"origin","minute_slot":0,"frequency":1}
        ])
    );
    assert_eq!(worker_values(&request, &chunks, false, 3, 3), expected);
}

#[test]
fn triple_workers_preserve_prepared_native_u8_minutes_without_extracting_twice() {
    let chunks = [chunk(
        true,
        integers(&[7, 7, -2, 7]),
        dictionary(&[0, 0, 1, 0], &["same", "other"]),
        PrimitiveArray::new(vec![59_u8, 59, 0, 59], Validity::NonNullable).into_array(),
    )];
    let request = request(true);
    let expected = serial_values(&request, &chunks, true, 2);
    let minute = shardloom_extract_minute_derived_column("event_seconds");
    assert_eq!(expected[0]["frequency"], 3);
    assert_eq!(expected[0][&minute], 59);
    assert_eq!(expected[1][&minute], 0);
    assert_eq!(worker_values(&request, &chunks, true, 2, 3), expected);
}

#[test]
fn triple_workers_preserve_full_tie_order_before_offset_and_limit() {
    let chunks = [chunk(
        false,
        integers(&[7, -2, -2, -2, -2]),
        dictionary(&[0, 2, 1, 0, 3], &["a", "z", "a", "last"]),
        integers(&[0, 60, 0, 0, 120]),
    )];
    let request = request(false).with_offset(1);
    let expected = serial_values(&request, &chunks, false, 2);
    assert_eq!(
        expected,
        serde_json::json!([
            {"subject_code":-2,"phrase_label":"z","minute_slot":0,"frequency":1},
            {"subject_code":-2,"phrase_label":"a","minute_slot":1,"frequency":1}
        ])
    );
    assert_eq!(worker_values(&request, &chunks, false, 2, 3), expected);
}

#[test]
fn triple_workers_accept_empty_chunks_without_creating_groups() {
    let empty = chunk(
        false,
        integers(&[]),
        dictionary(&[], &["unused"]),
        integers(&[]),
    );
    let request = request(false);
    assert_eq!(
        worker_values(&request, std::slice::from_ref(&empty), false, 2, 3),
        serde_json::json!([])
    );
    let chunks = [
        empty.clone(),
        chunk(
            false,
            integers(&[4]),
            dictionary(&[0], &["kept"]),
            integers(&[-1]),
        ),
        empty,
    ];
    assert_eq!(
        worker_values(&request, &chunks, false, 2, 3),
        serial_values(&request, &chunks, false, 2)
    );
}

#[test]
fn triple_workers_bound_large_result_windows_by_actual_groups() {
    let empty = chunk(
        false,
        integers(&[]),
        dictionary(&[], &["unused"]),
        integers(&[]),
    );
    let tiny = chunk(
        false,
        integers(&[7, 7]),
        dictionary(&[0, 0], &["only"]),
        integers(&[1, 1]),
    );
    for (chunk, offset, limit) in [
        (empty, 0, 1 << 30),
        (tiny.clone(), 0, 1 << 30),
        (tiny, 1 << 30, 1),
    ] {
        let request = request(false).with_offset(offset);
        let chunks = std::slice::from_ref(&chunk);
        let expected = serial_values(&request, chunks, false, limit);
        assert_eq!(
            expected.as_array().unwrap().len(),
            usize::from(!chunk.is_empty() && offset == 0)
        );
        // The worker helper has only a 16 MiB pool: reserving the requested
        // billion-entry window instead of the actual group count must fail.
        assert_eq!(worker_values(&request, chunks, false, limit, 3), expected);
    }
}

#[test]
fn triple_workers_decline_nullable_roles_and_explicit_spill() {
    let columns = columns(false);
    let request = request(false);
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let session = VortexSession::default();
    for arrays in [
        [
            PrimitiveArray::new(vec![1_i64], Validity::AllValid).into_array(),
            dictionary(&[0], &["x"]),
            integers(&[0]),
        ],
        [
            integers(&[1]),
            VarBinViewArray::from_iter_nullable_str([Some("x")]).into_array(),
            integers(&[0]),
        ],
        [
            integers(&[1]),
            dictionary(&[0], &["x"]),
            PrimitiveArray::new(vec![0_i64], Validity::AllValid).into_array(),
        ],
    ] {
        let [numeric, text, minute] = arrays;
        let chunk = chunk(false, numeric, text, minute);
        let states =
            GroupedAggregateStates::new(&request, Some(1), &columns, false, false).unwrap();
        let admitted = CountWorkers::admit(
            &states,
            chunk.dtype(),
            &columns,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(3, 4).unwrap(),
            &session,
            &memory,
            None,
        )
        .unwrap();
        assert!(!matches!(admitted, Some(CountWorkers::Triple(_))));
        drop(admitted);
    }
    let request = request.with_spill(
        VortexAggregateSpillPolicy::new(
            std::env::temp_dir().join("shardloom-triple-admission-only"),
            8 << 20,
            4 << 20,
        )
        .unwrap(),
    );
    let chunk = chunk(
        false,
        integers(&[1]),
        dictionary(&[0], &["x"]),
        integers(&[0]),
    );
    let states = GroupedAggregateStates::new(&request, Some(1), &columns, false, false).unwrap();
    assert!(
        CountWorkers::admit(
            &states,
            chunk.dtype(),
            &columns,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(3, 4).unwrap(),
            &session,
            &memory,
            None,
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn triple_workers_reject_invalid_prepared_minutes_in_a_losing_group() {
    let columns = columns(true);
    let request = request(true);
    let chunks = [
        chunk(
            true,
            integers(&[1, 1, 1]),
            dictionary(&[0, 0, 0], &["winner"]),
            integers(&[4, 4, 4]),
        ),
        chunk(
            true,
            integers(&[99]),
            dictionary(&[0], &["loser"]),
            integers(&[60]),
        ),
    ];
    for parallelism in [1, 3] {
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let session = VortexSession::default();
        let mut states =
            GroupedAggregateStates::new(&request, Some(1), &columns, false, false).unwrap();
        let mut workers = CountWorkers::admit(
            &states,
            chunks[0].dtype(),
            &columns,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
            &session,
            &memory,
            None,
        )
        .unwrap()
        .expect("prepared triple admitted");
        assert!(matches!(&workers, CountWorkers::Triple(_)));
        assert!(workers.submit(&chunks[0], &mut states).unwrap());
        let error = match workers.submit(&chunks[1], &mut states) {
            Err(error) => error,
            Ok(true) => workers
                .finish(&mut states)
                .expect_err("invalid prepared minute must fail before final selection"),
            Ok(false) => panic!("admitted triple keys must not request serial replay"),
        };
        assert!(error.to_string().contains("minute"), "{error}");
        assert!(
            states.numeric_minute_string_count_groups.is_none(),
            "failed workers must not install a partial result"
        );
        drop((workers, states, session));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn triple_worker_source_precheck_admits_raw_and_prepared_renamed_roles() {
    use super::aggregate_count_workers::{request_may_be_admitted, restore_provider_drivers};
    use crate::VortexQueryPrimitiveRequest;
    use shardloom_core::DatasetUri;

    for prepared in [false, true] {
        let chunk = chunk(
            prepared,
            integers(&[7]),
            dictionary(&[0], &["x"]),
            integers(&[1]),
        );
        let query = VortexQueryPrimitiveRequest::simple_aggregate(
            DatasetUri::new("renamed-triples.vortex").unwrap(),
            request(prepared),
        )
        .with_source_order_limit(1);
        assert!(
            request_may_be_admitted(
                &query,
                crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
                    .expect("explicit fixture allocation")
            ),
            "prepared={prepared}"
        );
        assert!(
            !restore_provider_drivers(
                &query,
                chunk.dtype(),
                crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
                    .expect("explicit fixture allocation")
            ),
            "prepared={prepared}"
        );
    }
}

#[test]
fn triple_worker_cancellation_after_committed_updates_releases_every_lease() {
    let columns = columns(false);
    let request = request(false);
    let chunk = chunk(
        false,
        integers(&[7, 7]),
        dictionary(&[0, 0], &["x"]),
        integers(&[1, 1]),
    );
    for parallelism in [1, 3] {
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let session = VortexSession::default();
        let mut states =
            GroupedAggregateStates::new(&request, Some(1), &columns, false, false).unwrap();
        let mut workers = CountWorkers::admit(
            &states,
            chunk.dtype(),
            &columns,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
            &session,
            &memory,
            None,
        )
        .unwrap()
        .unwrap();
        assert!(workers.submit(&chunk, &mut states).unwrap());
        let CountWorkers::Triple(triple) = &mut workers else {
            panic!("triple workers required");
        };
        triple.drain(&mut states).unwrap();
        assert!(triple.has_committed_groups());
        assert!(workers.submit(&chunk, &mut states).unwrap());
        let CountWorkers::Triple(triple) = &workers else {
            panic!("triple workers required");
        };
        // Cancellation must reject final publication even if the pending
        // receipt completed before cancellation; no scheduling race is assumed.
        assert!(memory.snapshot().reserved_bytes > 0);
        triple.cancel_for_test();
        let error = workers
            .finish(&mut states)
            .expect_err("cancelled work must not finalize");
        assert!(error.to_string().contains("cancel"), "{error}");
        assert!(states.numeric_minute_string_count_groups.is_none());
        drop((workers, states, session));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn triple_worker_buffer_pressure_after_committed_updates_fails_without_serial_replay() {
    let columns = columns(false);
    let request = request(false);
    let chunk = chunk(
        false,
        integers(&[7, 7]),
        dictionary(&[0, 0], &["x"]),
        integers(&[1, 1]),
    );
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let session = VortexSession::default();
    let mut states =
        GroupedAggregateStates::new(&request, Some(1), &columns, false, false).unwrap();
    let mut workers = CountWorkers::admit(
        &states,
        chunk.dtype(),
        &columns,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap(),
        &session,
        &memory,
        None,
    )
    .unwrap()
    .unwrap();
    assert!(workers.submit(&chunk, &mut states).unwrap());
    let CountWorkers::Triple(triple) = &workers else {
        panic!("triple workers required");
    };
    assert!(triple.has_committed_groups());
    let snapshot = memory.snapshot();
    let pressure = memory
        .reserve(snapshot.limit_bytes - snapshot.reserved_bytes)
        .unwrap();
    let error = workers
        .submit(&chunk, &mut states)
        .expect_err("capacity denial must not request serial replay");
    assert!(
        error.to_string().contains("memory reservation denied"),
        "{error}"
    );
    assert!(memory.snapshot().denied_reservations > 0);
    assert!(states.numeric_minute_string_count_groups.is_none());
    drop((workers, states, session, pressure));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn triple_worker_state_growth_denial_after_committed_updates_is_fatal_and_releases_leases() {
    let columns = columns(false);
    let request = request(false);
    let first = chunk(
        false,
        integers(&[7, 7]),
        dictionary(&[0, 0], &["x"]),
        integers(&[1, 1]),
    );
    let growing = chunk(
        false,
        integers(&(100_i64..228).collect::<Vec<_>>()),
        dictionary(&[0; 128], &["x"]),
        integers(&[1; 128]),
    );
    for parallelism in [1, 3] {
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let session = VortexSession::default();
        let mut states =
            GroupedAggregateStates::new(&request, Some(1), &columns, false, false).unwrap();
        let mut workers = CountWorkers::admit(
            &states,
            first.dtype(),
            &columns,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
            &session,
            &memory,
            None,
        )
        .unwrap()
        .unwrap();
        assert!(workers.submit(&first, &mut states).unwrap());
        let CountWorkers::Triple(triple) = &mut workers else {
            panic!("triple workers required");
        };
        triple.drain(&mut states).unwrap();
        assert!(triple.has_committed_groups());
        assert_eq!(memory.snapshot().denied_reservations, 0);
        // Fault is consumed only when a persistent partition needs to grow.
        // Buffer reservation must succeed before this failure is exercised.
        triple.deny_next_state_growth_for_test();
        let error = match workers.submit(&growing, &mut states) {
            Err(error) => error,
            Ok(true) => workers
                .finish(&mut states)
                .expect_err("worker state growth denial must fail completion"),
            Ok(false) => panic!("committed triple state must not replay into serial state"),
        };
        assert!(
            error.to_string().contains("memory reservation denied"),
            "{error}"
        );
        assert!(memory.snapshot().denied_reservations > 0);
        assert!(states.numeric_minute_string_count_groups.is_none());
        drop((workers, states, session));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

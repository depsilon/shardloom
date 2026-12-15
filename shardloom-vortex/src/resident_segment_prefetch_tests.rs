use super::*;
use futures::{FutureExt as _, executor::block_on};
use std::sync::atomic::{AtomicUsize, Ordering};
use vortex::buffer::ByteBufferMut;
use vortex::layout::segments::SegmentFuture;
use vortex::{array::buffer::BufferHandle, layout::segments::SegmentSource};

struct CountingDemand {
    requests: Arc<AtomicUsize>,
}

impl SegmentSource for CountingDemand {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let requests = Arc::clone(&self.requests);
        let bytes = if *id == 0 { [0xAA; 64] } else { [0xBB; 64] };
        async move {
            requests.fetch_add(1, Ordering::SeqCst);
            let buf = ByteBufferMut::copy_from_aligned(bytes, Alignment::new(1)).freeze();
            Ok(BufferHandle::new_host(buf))
        }
        .boxed()
    }
}

fn span(id: u32, offset: u64, length: u32) -> SegmentByteSpan {
    SegmentByteSpan {
        id: SegmentId::from(id),
        offset,
        length,
        alignment: Alignment::new(1),
    }
}

#[test]
fn coalescing_merges_within_gap_range_and_four_x_amplification_caps() {
    let policy = SegmentPrefetchPolicy {
        gap_limit_bytes: 128,
        coalesced_range_limit_bytes: 1024,
        read_amplification_numerator: 4,
        read_amplification_denominator: 1,
    };

    // Adjacent/nearby segments within 128B gap and <= 4x amplification coalesce.
    let ranges = plan_coalesced_byte_ranges(
        &[span(2, 200, 100), span(0, 0, 100), span(0, 0, 100)],
        &policy,
    );
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0].start_offset, 0);
    assert_eq!(ranges[0].end_offset, 300);
    assert_eq!(ranges[0].useful_bytes, 200);
    assert_eq!(ranges[0].segments.len(), 2);

    // Gap > max_gap_bytes splits ranges.
    let split_gap = plan_coalesced_byte_ranges(&[span(0, 0, 100), span(1, 300, 100)], &policy);
    assert_eq!(split_gap.len(), 2);

    // Amplification > 4x splits even when gap <= max_gap_bytes.
    // Seg 0: [0..10] (useful 10). Seg 1: [120..130] -> gap=110 <= 128, span=130, useful=20 -> 130/20 = 6.5x > 4x!
    let split_amp = plan_coalesced_byte_ranges(&[span(0, 0, 10), span(1, 120, 10)], &policy);
    assert_eq!(split_amp.len(), 2);

    // Total range > max_coalesced_range_bytes splits ranges.
    let split_size = plan_coalesced_byte_ranges(&[span(0, 0, 600), span(1, 610, 600)], &policy);
    assert_eq!(split_size.len(), 2);
}

#[test]
fn projected_segments_follow_sorted_positions_across_nested_chunk_boundaries() {
    use vortex::{
        array::dtype::{DType, Nullability, PType, StructFields},
        layout::{
            layout_children,
            layouts::{chunked::ChunkedLayout, flat::FlatLayout, struct_::StructLayout},
        },
        session::registry::ReadContext,
    };
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let flat = |id: u32, rows| {
        FlatLayout::new(
            rows,
            dtype.clone(),
            SegmentId::from(id),
            ReadContext::new([]),
        )
        .into_layout()
    };
    let chunked = |children: Vec<LayoutRef>| {
        let rows = children.iter().map(|child| child.row_count()).sum();
        ChunkedLayout::new(rows, dtype.clone(), layout_children(children)).into_layout()
    };
    let payload = chunked(vec![
        flat(0, 3),
        flat(1, 0),
        flat(2, 0),
        chunked(vec![flat(3, 2), flat(4, 4)]),
        flat(5, 1),
        flat(6, 0),
    ]);
    let layout = StructLayout::new(
        10,
        DType::Struct(
            StructFields::from_iter([("data", dtype.clone()), ("unused", dtype.clone())]),
            Nullability::NonNullable,
        ),
        vec![payload, flat(7, 10)],
    )
    .into_layout();
    let token = CancellationToken::default();
    let collect =
        |rows: &[u64]| collect_projected_segment_ids(&layout, &["data".into()], rows, 16, &token);
    assert_eq!(collect(&[]).unwrap(), [] as [SegmentId; 0]);
    assert_eq!(collect(&[3, 3, 4]).unwrap(), [SegmentId::from(3)]);
    assert_eq!(
        collect(&[0, 2, 5, 8, 9]).unwrap(),
        [0, 4, 5].map(SegmentId::from)
    );
    assert_eq!(
        collect_projected_segment_ids(&layout, &[], &[0, 5, 9], 1, &token).unwrap(),
        [SegmentId::from(0)]
    );
    assert!(collect(&[2, 1]).is_err());
    assert!(collect(&[10]).is_err());
    token.cancel();
    assert!(collect(&[0]).is_err());
}

fn segments() -> [SegmentSpec; 2] {
    [0, 96].map(|offset| SegmentSpec {
        offset,
        length: 64,
        alignment: Alignment::new(1),
    })
}

#[test]
fn prefetch_never_reopens_a_replaced_source_for_late_payloads() {
    use crate::resident_session::SourceIdentity;
    let temp = std::env::temp_dir().join(format!(
        "shardloom-held-prefetch-{}.bin",
        std::process::id()
    ));
    std::fs::write(&temp, [0xAA; 160]).unwrap();
    let identity = SourceIdentity::capture(&temp).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let cache = ScanSegmentReuse::new(
        Arc::new(CountingDemand {
            requests: Arc::clone(&calls),
        }),
        memory.clone(),
        SegmentReusePolicy::default(),
        move || identity.validate().map_err(|error| vortex_err!("{error}")),
    )
    .unwrap();
    let token = CancellationToken::default();
    let prime = |id| {
        block_on(prefetch_segments(
            &cache,
            &segments(),
            &[SegmentId::from(id)],
            &memory,
            &token,
        ))
    };
    prime(0_u32).unwrap();
    std::fs::remove_file(&temp).unwrap();
    std::fs::write(&temp, [0xBB; 160]).unwrap();
    let result = prime(1_u32);
    std::fs::remove_file(&temp).unwrap();
    assert!(result.is_err());
    assert!(block_on(cache.request(SegmentId::from(0))).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop(cache);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bounded_prefetch_uses_one_provider_and_holds_credit_through_the_last_slice() {
    let pool = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let demand: Arc<dyn SegmentSource> = Arc::new(CountingDemand {
        requests: Arc::clone(&calls),
    });
    let cache = ScanSegmentReuse::new(
        Arc::clone(&demand),
        pool.clone(),
        SegmentReusePolicy::default(),
        || Ok(()),
    )
    .unwrap();
    let ids = [SegmentId::from(0), SegmentId::from(1)];
    let start = pool.snapshot().reserved_bytes;
    block_on(prefetch_segments(&cache, &segments(), &ids, &pool, &token)).unwrap();
    block_on(prefetch_segments(
        &cache,
        &segments(),
        &[ids[1], ids[1]],
        &pool,
        &token,
    ))
    .unwrap();
    let left = block_on(cache.request(ids[0])).unwrap();
    let right = block_on(cache.request(ids[1])).unwrap();
    assert_eq!(left.as_host().as_slice(), &[0xAA; 64]);
    assert_eq!(right.as_host().as_slice(), &[0xBB; 64]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(cache.snapshot().unwrap().retained_entries, 2);
    assert_eq!(cache.snapshot().unwrap().counters.hits, 3);
    let last = right.as_host().slice(0..1);
    drop((left, right));
    cache.close().unwrap();
    assert!(pool.snapshot().reserved_bytes > start);
    drop(cache);
    assert!(pool.snapshot().reserved_bytes >= 64);
    assert_eq!(last.as_slice(), &[0xBB]);
    drop(last);
    assert_eq!(pool.snapshot().reserved_bytes, 0);

    // With insufficient retention credit the scan can still request its
    // segment. No speculative read or replay is required.
    let cache = ScanSegmentReuse::new(
        demand,
        pool.clone(),
        SegmentReusePolicy {
            max_retained_bytes: 32,
            ..SegmentReusePolicy::default()
        },
        || Ok(()),
    )
    .unwrap();
    block_on(prefetch_segments(&cache, &segments(), &ids, &pool, &token)).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        block_on(cache.request(ids[0]))
            .unwrap()
            .as_host()
            .as_slice(),
        &[0xAA; 64]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    token.cancel();
    assert!(block_on(prefetch_segments(&cache, &segments(), &ids, &pool, &token)).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    drop(cache);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[cfg(all(feature = "vortex-write", unix))]
fn write_wide_sort_prefetch_fixture(path: &std::path::Path) {
    use vortex::VortexSessionDefault as _;
    use vortex::array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray, VarBinViewArray},
        validity::Validity,
    };
    use vortex::file::WriteOptionsSessionExt as _;
    use vortex::io::runtime::{BlockingRuntime as _, single::SingleThreadRuntime};
    use vortex::io::session::RuntimeSessionExt as _;
    use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex::session::VortexSession;

    let _ = std::fs::remove_file(path);
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let rows_i64 = 32_i64;
    let rows = usize::try_from(rows_i64).unwrap();
    let array = StructArray::try_new(
        ["key", "c0", "c1", "c2", "c3", "c4", "c5", "c6"].into(),
        vec![
            PrimitiveArray::from_iter((0..rows_i64).rev()).into_array(),
            VarBinViewArray::from_iter_str((0..rows).map(|i| format!("payload-{i:03}")))
                .into_array(),
            PrimitiveArray::from_iter(0..rows_i64).into_array(),
            PrimitiveArray::from_iter(0..rows_i64).into_array(),
            PrimitiveArray::from_iter(0..rows_i64).into_array(),
            PrimitiveArray::from_iter(0..rows_i64).into_array(),
            PrimitiveArray::from_iter(0..rows_i64).into_array(),
            PrimitiveArray::from_iter(0..rows_i64).into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let mut f = std::fs::File::create(path).unwrap();
    session
        .write_options()
        .with_strategy(Arc::new(FlatLayoutStrategy::default()))
        .blocking(&runtime)
        .write(&mut f, array.to_array_iterator())
        .unwrap();
}

#[cfg(all(feature = "vortex-write", unix))]
#[test]
fn wide_sort_late_materialization_uses_coalesced_prefetch_and_preserves_evidence() {
    use crate::{
        VortexLocalPrimitiveExecutionPolicy, VortexQueryPrimitiveRequest, VortexSortRowsRequest,
        local_primitives::{
            execute_vortex_local_primitive_with_policy, inspect_selected_sort_rows,
        },
        resident_session::ResidentVortexSession,
    };
    use shardloom_core::DatasetUri;
    use shardloom_plan::ProjectionRequest;

    let temp = std::env::temp_dir().join(format!(
        "shardloom-prefetch-sort-{}.vortex",
        std::process::id()
    ));
    write_wide_sort_prefetch_fixture(&temp);

    let uri = DatasetUri::new(temp.display().to_string()).unwrap();
    let request = VortexQueryPrimitiveRequest::sort_rows(
        uri,
        ProjectionRequest::All,
        None,
        VortexSortRowsRequest::new(vec![crate::VortexAggregateOrderExpr::new("key", false)]),
        3,
    );
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
    let resident = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let columns = vec!["key".to_string(), "c0".to_string(), "c6".to_string()];
    let materialized = resident
        .with_native_execution_context(&CancellationToken::default(), |context| {
            inspect_selected_sort_rows(&temp, &columns, &[31, 30, 29], context)
        })
        .unwrap();
    assert_eq!(
        materialized.1,
        serde_json::json!([
            [0, "payload-031", 31],
            [1, "payload-030", 30],
            [2, "payload-029", 29]
        ])
    );
    drop(materialized);
    assert_eq!(resident.snapshot().memory.reserved_bytes, 0);

    let report = execute_vortex_local_primitive_with_policy(&request, policy).unwrap();
    let summary = report.result_summary.as_deref().unwrap();
    let (_, json_str) = summary.split_once(" values=").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(json_str).unwrap();
    assert_eq!(parsed["values"][0]["key"], serde_json::json!(0));
    assert_eq!(parsed["values"][1]["key"], serde_json::json!(1));
    assert_eq!(parsed["values"][2]["key"], serde_json::json!(2));
    let _ = std::fs::remove_file(&temp);
}

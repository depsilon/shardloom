//! A Vortex import must keep a rich bounded sort independent of input fragmentation.

use super::super::indexed::Indexed;
use super::*;
use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;

#[test]
fn direct_vortex_top_k_preserves_rich_values_across_import_boundaries() {
    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("rank.vortex");
    let batches = (0..4).map(|i| batch(i * 2048, 2048)).collect::<Vec<_>>();
    input.write("source.arrow", &batches, None);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    input
        .with_policy(policy, |scan| scan)
        .write(&path, Format::Vortex, false)
        .unwrap();
    let scan = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
        projection: ProjectionRequest::All,
        predicate: None,
    });
    let plan = limit(
        sorted(
            scan,
            vec![
                key("key", true, NullOrder::Last),
                key("tie", true, NullOrder::Last),
            ],
        ),
        3,
        31,
    );
    let prepared = prepare_relational(&plan, policy).unwrap();
    let pool = prepared.session.shared_memory_pool();
    #[cfg(debug_assertions)]
    let work = crate::local_primitives::native_relational_observation::Session::start();
    // The ordinary native consumer reads 8,192-row ranges and hands smaller
    // views to the ordering operator. JSON collection alone sizes reads to
    // its own output batch and can miss those wrapped views.
    let mut sink = crate::local_primitives::collect::JsonRows::new(&pool, 1 << 20, true).unwrap();
    let execution = prepared
        .for_each_batch(&CancellationToken::default(), |array, context| {
            sink.append_native(&array, context)
        })
        .unwrap();
    #[cfg(debug_assertions)]
    let counts = work.finish();
    assert!(execution.native_io_certificate.is_certified());
    let result = sink.finish().unwrap();
    let actual = result
        .value()
        .lines()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        reference((0..8192).collect(), true, NullOrder::Last, 3, 31)
    );
    drop((execution, result));
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    #[cfg(debug_assertions)]
    {
        assert_eq!(counts.sort_streaming_prefix_rows_validated, 8192);
        assert_eq!(counts.sort_numeric_prefixes, 1);
        assert_eq!(counts.sort_streaming_prefix_rows_copied, 34);
        assert_eq!(counts.decimal_width_proved_rows, 8192);
        assert!(
            counts.decimal_provider_calls <= 4 + counts.sort_streaming_prefix_rows_copied,
            "reassembled {} decimal rows in {} calls, {} winners",
            counts.decimal_provider_rows,
            counts.decimal_provider_calls,
            counts.sort_streaming_prefix_rows_copied
        );
    }
}

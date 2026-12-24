//! A stored projection can retain its dictionary and still release each
//! source batch after a stable bounded order.
use super::*;
use vortex::array::{
    arrays::{DictArray, ExtensionArray, VarBinViewArray},
    dtype::Nullability,
};
use vortex::extension::datetime::{TimeUnit, Timestamp};

const ROWS: usize = 8192;
const LABELS: [Option<&str>; 5] = [Some(""), None, Some("δ"), Some("東京"), Some("ordinary")];

fn instant(row: usize) -> Option<i64> {
    (!row.is_multiple_of(13)).then(|| i64::try_from((row * 37) % 67).unwrap() - 33)
}

fn dictionary_input(chunk_rows: usize) -> Fixture {
    let codes =
        PrimitiveArray::from_iter((0..ROWS).map(|row| u8::try_from(row % LABELS.len()).unwrap()))
            .into_array();
    let text = DictArray::try_new(
        codes,
        VarBinViewArray::from_iter_nullable_str(LABELS).into_array(),
    )
    .unwrap()
    .into_array();
    let timestamps = ExtensionArray::new(
        Timestamp::new(TimeUnit::Microseconds, Nullability::Nullable).erased(),
        PrimitiveArray::from_option_iter((0..ROWS).map(instant)).into_array(),
    )
    .into_array();
    Fixture::new(
        StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_iter(0..i64::try_from(ROWS).unwrap()).into_array(),
            ),
            ("stamp", timestamps),
            ("label", text),
        ])
        .unwrap()
        .into_array(),
        chunk_rows,
    )
}

fn ordered_lengths(fixture: &Fixture) -> VortexRelationalPlan {
    let computed = project(
        fixture.scan(),
        vec![
            ("id", column("id")),
            ("when", column("stamp")),
            ("bytes", call("octet_length", vec![column("label")])),
        ],
    );
    let mut ranked = sort(computed, "when");
    let VortexRelationalPlan::Sort(ref mut binding) = ranked else {
        unreachable!()
    };
    binding.keys[0].descending = true;
    binding.keys[0].nulls = Some(crate::relational_query::VortexRelationalNullOrder::Last);
    binding.keys.push(VortexRelationalOrderKey {
        column: ColumnRef::new("id").unwrap(),
        descending: true,
        nulls: None,
    });
    project(
        range(ranked, 31, 5),
        vec![("id", column("id")), ("bytes", column("bytes"))],
    )
}

#[test]
fn bounded_temporal_order_keeps_dictionary_lengths_until_winner_selection() {
    for chunk_rows in [2048, 1024] {
        check_ordered_lengths(chunk_rows);
    }
}

fn check_ordered_lengths(chunk_rows: usize) {
    let fixture = dictionary_input(chunk_rows);
    let plan = ordered_lengths(&fixture);
    let mut order = (0..ROWS).collect::<Vec<_>>();
    order.sort_by_key(|&row| std::cmp::Reverse((instant(row), row)));
    let expected = order[5..36].iter().map(|&row| {
        serde_json::json!({"id": row, "bytes": LABELS[row % LABELS.len()].map(str::len)})
    }).collect::<Vec<_>>();
    for form in [plan.clone(), plan.compact_streaming()] {
        let prepared = prepare_relational(&form, policy()).unwrap();
        let memory = prepared.session.memory().clone();
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let session = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        let work = session.finish();
        assert_eq!(json_rows(&result), expected);
        let certificate = &result.execution.native_io_certificate;
        assert!(certificate.is_certified());
        assert!(!certificate.fallback_attempted);
        let proof = &certificate.source_pushdown_report.proof_basis;
        let fields = proof
            .split_whitespace()
            .filter(|field| {
                field.starts_with("dictionary_text_") || field.starts_with("streaming_ordering_")
            })
            .collect::<Vec<_>>();
        for fact in [
            "dictionary_text_retained_dictionary_rows=8192",
            "dictionary_text_row_kernel_calls=0",
            "streaming_ordering_prefix_rows_validated=8192",
        ] {
            assert!(fields.contains(&fact), "missing {fact} in {fields:?}");
        }
        // Two physical chunks in one read keep independent codebooks.
        // Only four non-null values in each leaf call the length kernel.
        let calls = format!(
            "dictionary_text_dictionary_kernel_calls={}",
            4 * ROWS / chunk_rows
        );
        assert!(fields.contains(&calls.as_str()), "{fields:?}");
        #[cfg(debug_assertions)]
        {
            assert_eq!(work.sort_retained_ordinals, 36);
            assert_eq!(work.sort_output_rows_constructed, 36);
            assert!(work.sort_numeric_prefixes > 1);
            assert!(work.sort_streaming_prefix_batches > 1);
            assert!(work.sort_streaming_prefix_peak_rows <= 4 * 36);
            assert!(work.sort_streaming_prefix_rows_copied < ROWS as u64);
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
        drop(prepared);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

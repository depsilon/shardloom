//! Exercise real dictionary resets and mixed pages through the admitted reader.

use super::*;
use parquet::{
    basic::{Compression, Encoding},
    file::properties::WriterVersion,
};
use vortex::array::dtype::PType;

const GROUP: usize = 4_099;

fn coefficient(row: usize) -> Option<i64> {
    let offset = row % GROUP;
    if (2_048..2_304).contains(&offset) || offset.is_multiple_of(17) {
        return None;
    }
    let sign = if row < GROUP { -1 } else { 1 };
    Some(
        sign * if offset < 1024 {
            91
        } else {
            i64::try_from(offset).unwrap()
        },
    )
}

fn mixed(version: WriterVersion) -> Fixture {
    let fixture = Fixture::empty(2 * GROUP);
    let values = Int64Array::from_iter((0..fixture.rows).map(coefficient));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)])),
        vec![Arc::new(values)],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_writer_version(version)
        .set_encoding(Encoding::PLAIN)
        .set_compression(Compression::SNAPPY)
        .set_write_batch_size(128)
        .set_data_page_row_count_limit(256)
        .set_dictionary_page_size_limit(512)
        .set_max_row_group_row_count(Some(GROUP))
        .build();
    let mut writer = ArrowWriter::try_new(
        fs::File::create(fixture.path()).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fixture
}

fn read_mixed(
    fixture: &Fixture,
    session: &ResidentVortexSession,
    context: &NativeExecutionContext<'_>,
    cancel_after_rows: Option<u64>,
) -> Result<()> {
    let source = LocalColumnarSource::admit(
        &fixture.path(),
        "parquet",
        context.memory(),
        context.cancellation(),
    )?;
    let prepared = source.prepare(&demand(&["a"], None), session, context.cancellation())?;
    let column = IntegerColumn {
        name: "a",
        ptype: PType::I64,
        needs_sum: true,
        needs_bounds: true,
        facts: IntegerFacts::default(),
    };
    let mut plan = prepared
        .integer_page_plan(&[column], context)?
        .expect("mixed projection");
    plan.cancel_after_rows = cancel_after_rows;
    let partial = prepared.read_integer_pages(0..prepared.row_group_count(), &plan, context)?;
    assert!(
        cancel_after_rows.is_none(),
        "partial output escaped cancellation"
    );
    let expected = (0..fixture.rows).filter_map(coefficient);
    let facts = partial.totals.values[0].reduction.facts();
    assert_eq!(facts.count, expected.clone().count() as u64);
    assert_eq!(facts.sum, Some(expected.clone().map(i128::from).sum()));
    assert_eq!(facts.bounds, expected.clone().min().zip(expected.max()));
    let work = partial.work;
    assert_eq!((work.codes + work.plain) as u64, facts.count);
    assert!(work.repeated > 0 && work.repeated < work.codes);
    assert!(work.dictionary_entries > 2 && work.plain > 0);
    assert_eq!(work.to_plain, 2);
    let report = partial.report;
    assert_eq!(report.rows_decoded, fixture.rows as u64);
    assert_eq!(
        report.data_read_requests, 2,
        "cancelled input was published"
    );
    assert_eq!(report.selected_chunk_bytes_read, report.data_read_bytes);
    assert!(report.data_read_bytes > 0);
    prepared.complete_region_selection(context)?;
    let memory = context.memory().snapshot();
    assert!(memory.peak_reserved_bytes <= memory.limit_bytes);
    eprintln!(
        "mixed rows={} valid={} entries={} codes={} repeated={} plain={} transitions={} wire={} scratch={} workspace={} peak={}",
        report.rows_decoded,
        facts.count,
        work.dictionary_entries,
        work.codes,
        work.repeated,
        work.plain,
        work.to_plain,
        report.data_read_bytes,
        integer_pages::scratch_bytes(1),
        plan.workspace,
        memory.peak_reserved_bytes,
    );
    Ok(())
}

#[test]
fn integer_pages_cancel_mid_group_then_retry_mixed_versions_and_resets() {
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        let fixture = mixed(version);
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let pool = session.shared_memory_pool();
        let token = CancellationToken::default();
        // The first group is already staged. The second has consumed one tile.
        let error = session
            .with_native_execution_context(&token, |context| {
                read_mixed(&fixture, &session, context, Some((GROUP + 1024) as u64))
            })
            .unwrap_err();
        assert!(token.is_cancelled());
        assert_eq!(error.to_string(), token.check().unwrap_err().to_string());
        assert_eq!(pool.snapshot().reserved_bytes, 0);
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                read_mixed(&fixture, &session, context, None)
            })
            .unwrap();
        drop(session);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

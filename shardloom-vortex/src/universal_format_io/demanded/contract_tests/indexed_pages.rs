// SPDX-License-Identifier: Apache-2.0
//! Compare the ordinary selected-chunk transport with the provider's
//! page transport on the same held file. No production dispatch changes.
use super::*;
use arrow_array::{ArrayRef, ListArray, types::Int64Type};
use parquet::{
    arrow::arrow_reader::ArrowReaderOptions,
    file::{
        metadata::{
            ColumnChunkMask, PageIndexPolicy, ParquetMetaDataReader, page_index::PageIndexBuilder,
        },
        properties::EnabledStatistics,
    },
};
use std::sync::atomic::Ordering;
use vortex::{buffer::BitBuffer, mask::Mask};

const ROWS: u64 = 32_768;
const GROUP: SourceGroup = SourceGroup {
    file: 0,
    index: 0,
    first_row: 0,
    rows: ROWS,
};
const SPARSE: &[u64] = &[0, 7, 1023, 1024, 1025, 20257, ROWS - 1];

fn value(i: u64) -> Option<i64> {
    (!i.is_multiple_of(7)).then_some(i64::try_from((i * 137) % 4093).unwrap() - 2001)
}

fn fixture(values: ArrayRef, dictionary: bool, indexed: bool) -> ParquetFixture {
    let fixture = ParquetFixture::new("indexed-selection", 2, 2);
    let batch = RecordBatch::try_from_iter([("v", values)]).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(usize::try_from(ROWS).unwrap()))
        .set_data_page_row_count_limit(1024)
        .set_write_batch_size(1024)
        .set_dictionary_enabled(dictionary)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(!indexed)
        .build();
    let mut writer = ArrowWriter::try_new(
        fs::File::create(&fixture.path).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fixture
}

fn flat(dictionary: bool, indexed: bool) -> ParquetFixture {
    fixture(
        Arc::new(Int64Array::from_iter((0..ROWS).map(value))),
        dictionary,
        indexed,
    )
}

fn with_file(
    fixture: &ParquetFixture,
    check: impl FnOnce(
        &ResidentVortexSession,
        &NativeExecutionContext<'_>,
        &ArrowReaderMetadata,
        &OwnedLocalRead,
        &LocalReadMetrics,
    ) -> Result<()>,
) {
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
            let file = source.parquet_file(0);
            let metrics = Arc::new(LocalReadMetrics::default());
            let reader =
                ctx.local_source_reader(Arc::clone(file.identity), Arc::clone(&metrics))?;
            // The fixture has a single leaf and at most 32 page locations.
            let _index_workspace = memory.reserve(64 << 10)?;
            metrics.completed_ranges.get_or_init(Default::default);
            check(&session, ctx, file.metadata, &reader, &metrics)?;
            source.validate_generation()
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn load_offsets(
    metadata: &ArrowReaderMetadata,
    input: &OwnedLocalRead,
) -> Result<ArrowReaderMetadata> {
    let mut reader = ParquetMetaDataReader::new_with_metadata(metadata.metadata().as_ref().clone())
        .with_offset_index_policy(PageIndexPolicy::Required)
        .with_offset_index_mask(ColumnChunkMask::row_groups_and_columns([0], [0]));
    reader.read_page_indexes(input).map_err(failed)?;
    ArrowReaderMetadata::try_new(
        Arc::new(reader.finish().map_err(failed)?),
        ArrowReaderOptions::new(),
    )
    .map_err(failed)
}

fn rows(
    positions: &[u64],
    session: &ResidentVortexSession,
    ctx: &NativeExecutionContext<'_>,
) -> Result<parquet_reader::Rows> {
    let selected = if positions.len() <= SPARSE.len() {
        selection::GroupSelection::winners(positions, 0, ROWS, ctx)?
    } else {
        let mut selected = selection::GroupRows::new(ROWS, ctx)?;
        let mask = Mask::from_buffer(BitBuffer::from_iter(
            (0..ROWS).map(|i| positions.binary_search(&i).is_ok()),
        ));
        selected.append(0, &mask, session, ctx)?;
        selected.finish()?
    };
    Ok(parquet_reader::Rows::Sparse(selected))
}

type Read = (
    parquet_reader::PhysicalReader,
    u64,
    Option<selection::Cursor>,
);
fn values((mut reader, expected, mut cursor): Read) -> Result<Vec<(u64, Option<i64>)>> {
    let mut output = Vec::new();
    for batch in &mut reader.batches {
        let batch = batch.map_err(failed)?;
        let payload = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let positions = cursor.as_mut().unwrap().take(batch.num_rows())?.positions();
        output.extend(positions.into_iter().zip(payload.iter()));
    }
    assert_eq!(output.len() as u64, expected);
    Ok(output)
}

// Determine which pages intersect the original positions independently of
// RowSelection, including the dictionary before the first data page.
fn requested_ranges(metadata: &ArrowReaderMetadata, positions: &[u64]) -> Vec<(u64, u64)> {
    let index = metadata.metadata().page_index_for_row_group(0);
    let pages = index.page_locations(0).unwrap();
    let chunk = metadata.metadata().row_group(0).column(0);
    let (start, len) = chunk.byte_range();
    let offset = chunk.offset_index_range().unwrap();
    let mut ranges = vec![(offset.start, offset.end - offset.start)];
    let data = u64::try_from(pages[0].offset).unwrap();
    if data > start {
        assert_eq!(
            chunk.dictionary_page_offset(),
            Some(i64::try_from(start).unwrap())
        );
        ranges.push((start, data - start));
    }
    assert_eq!(pages.len(), 32);
    let mut cursor = data;
    for (i, page) in pages.iter().enumerate() {
        assert_eq!(page.first_row_index, i64::try_from(i).unwrap() * 1024);
        assert_eq!(u64::try_from(page.offset).unwrap(), cursor);
        let bytes = u64::try_from(page.compressed_page_size).unwrap();
        let first = u64::try_from(page.first_row_index).unwrap();
        if positions
            .iter()
            .any(|&n| (first..first + 1024).contains(&n))
        {
            ranges.push((cursor, bytes));
        }
        cursor += bytes;
    }
    assert_eq!(cursor, start + len);
    ranges
}

fn compare(fixture: &ParquetFixture, positions: &[u64], sparse: bool) {
    with_file(fixture, |session, ctx, metadata, input, metrics| {
        let (start, len) = metadata.metadata().row_group(0).column(0).byte_range();
        let observed = metrics.completed_ranges.get().unwrap();
        let ordinary = values(rows(positions, session, ctx)?.open(
            metadata,
            GROUP,
            &[0],
            257,
            ctx.memory(),
            |physical, mask| chunks::SelectedChunks::read(input, physical, mask, GROUP, ctx, false),
        )?)?;
        let expected: Vec<_> = positions.iter().map(|&n| (n, value(n))).collect();
        assert_eq!(ordinary, expected);
        assert_eq!(*observed.lock().unwrap(), vec![(start, len)]);
        let indexed = load_offsets(metadata, input)?;
        let direct = values(rows(positions, session, ctx)?.open(
            &indexed,
            GROUP,
            &[0],
            257,
            ctx.memory(),
            |_, _| Ok(input.clone()),
        )?)?;
        assert_eq!(direct, expected);
        let mut ranges = requested_ranges(&indexed, positions);
        let read = metrics.bytes.load(Ordering::Relaxed) - len;
        // A skipped first row can defer the dictionary until after the
        // first selected page. Exact extents and multiplicity still match.
        let mut reads = observed.lock().unwrap()[1..].to_vec();
        reads.sort_unstable();
        ranges.sort_unstable();
        assert_eq!(reads, ranges);
        assert_eq!(read, ranges.iter().map(|r| r.1).sum::<u64>());
        assert_eq!(
            metrics.requests.load(Ordering::Relaxed),
            1 + ranges.len() as u64
        );
        eprintln!(
            "{} rows, whole chunk {len}, index + dictionary + selected pages {read} in {} reads",
            positions.len(),
            ranges.len()
        );
        if sparse {
            assert!(read < len);
        } else {
            assert!(read > len);
        }
        Ok(())
    });
}

#[test]
fn sparse_payloads_read_exact_pages_but_fragmentation_can_cost_more_than_a_chunk() {
    let fragmented: Vec<_> = (0..ROWS).step_by(2).collect();
    let dense: Vec<_> = (0..ROWS).filter(|i| i % 128 != 0).collect();
    for dictionary in [false, true] {
        let fixture = flat(dictionary, true);
        compare(&fixture, SPARSE, true);
        compare(&fixture, &fragmented, false);
        compare(&fixture, &dense, false);
    }
}

#[test]
fn missing_or_unreadable_index_leaves_the_chunk_selection_intact() {
    use std::io::{Seek, SeekFrom, Write};
    for damage in [false, true] {
        let fixture = flat(true, damage);
        if damage {
            let meta = ArrowReaderMetadata::load(
                &fs::File::open(&fixture.path).unwrap(),
                ArrowReaderOptions::new(),
            )
            .unwrap();
            let range = meta
                .metadata()
                .row_group(0)
                .column(0)
                .offset_index_range()
                .unwrap();
            let mut file = fs::OpenOptions::new()
                .write(true)
                .open(&fixture.path)
                .unwrap();
            file.seek(SeekFrom::Start(range.start)).unwrap();
            file.write_all(&vec![0; usize::try_from(range.end - range.start).unwrap()])
                .unwrap();
        }
        with_file(&fixture, |session, ctx, metadata, input, metrics| {
            let chunk = metadata.metadata().row_group(0).column(0);
            assert_eq!(chunk.offset_index_range().is_some(), damage);
            if damage {
                assert!(load_offsets(metadata, input).is_err());
            }
            let output = values(rows(SPARSE, session, ctx)?.open(
                metadata,
                GROUP,
                &[0],
                257,
                ctx.memory(),
                |physical, mask| {
                    chunks::SelectedChunks::read(input, physical, mask, GROUP, ctx, false)
                },
            )?)?;
            assert_eq!(
                output,
                SPARSE
                    .iter()
                    .map(|&row| (row, value(row)))
                    .collect::<Vec<_>>()
            );
            let ranges = metrics.completed_ranges.get().unwrap().lock().unwrap();
            assert_eq!(ranges.last(), Some(&chunk.byte_range()));
            assert_eq!(ranges.len(), 1 + usize::from(damage));
            Ok(())
        });
    }
}

#[test]
fn repeated_leaf_counts_are_not_flat_root_positions() {
    let lists = ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..ROWS).map(|i| Some([value(i), value(i + 1)])),
    );
    let fixture = fixture(Arc::new(lists), false, true);
    let meta = ArrowReaderMetadata::load(
        &fs::File::open(&fixture.path).unwrap(),
        ArrowReaderOptions::new(),
    )
    .unwrap();
    let chunk = meta.metadata().row_group(0).column(0);
    let leaf = meta.parquet_schema().column(0);
    assert!(chunk.offset_index_range().is_some());
    assert!(leaf.max_rep_level() > 0 && leaf.path().parts().len() > 1);
    assert_eq!(chunk.num_values(), 2 * i64::try_from(ROWS).unwrap());
    assert_eq!(
        meta.metadata().row_group(0).num_rows(),
        i64::try_from(ROWS).unwrap()
    );
}

#[test]
fn monotone_in_bounds_offsets_alone_do_not_certify_row_identity() {
    // Shift one row boundary without moving any data, changing chunk
    // lengths or breaking monotonicity. Check the real pages separately.
    let fixture = flat(false, true);
    with_file(&fixture, |session, ctx, metadata, input, _| {
        let indexed = load_offsets(metadata, input)?;
        let binding = indexed.metadata().page_index_for_row_group(0);
        let mut offsets = binding.offset_index(0).unwrap().clone();
        let row = 20 * 1024 + 3;
        let read = |metadata: &ArrowReaderMetadata| {
            values(rows(&[row], session, ctx)?.open(
                metadata,
                GROUP,
                &[0],
                257,
                ctx.memory(),
                |_, _| Ok(input.clone()),
            )?)
        };
        let actual = read(&indexed)?;
        assert_eq!(actual, vec![(row, value(row))]);
        offsets.page_locations[20].first_row_index += 1;
        assert!(
            offsets
                .page_locations
                .windows(2)
                .all(|pair| pair[0].first_row_index < pair[1].first_row_index)
        );
        let mut builder = PageIndexBuilder::try_new(1, 1).map_err(failed)?;
        builder.try_allocate_offset_indexes(1, 1).map_err(failed)?;
        builder
            .try_put_offset_index(offsets, 0, 0)
            .map_err(failed)?;
        let bad = indexed
            .metadata()
            .as_ref()
            .clone()
            .into_builder()
            .set_page_index(Some(Arc::new(builder.try_build().map_err(failed)?)))
            .build();
        let bad = ArrowReaderMetadata::try_new(Arc::new(bad), ArrowReaderOptions::new())
            .map_err(failed)?;
        // A provider may reject bad metadata. If it trusts it, the payload
        // comes from the preceding row even though the cursor is correct.
        if let Ok(observed) = read(&bad) {
            eprintln!("shifted boundary returned {observed:?} instead of {actual:?}");
            assert_eq!(observed, vec![(row, value(row - 1))]);
            assert_ne!(observed, actual);
        }
        Ok(())
    });
}

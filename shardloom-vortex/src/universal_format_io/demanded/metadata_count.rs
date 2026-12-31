//! Shared lifecycle for exact row counts and validated column statistics.

use super::{ColumnarReadReport, NativeExecutionContext, PreparedColumnarSource, Result, failed};
use parquet::file::metadata::ParquetMetaData;
use shardloom_exec::compute_pool::CancellationToken;

impl PreparedColumnarSource {
    pub(crate) fn exact_metadata(
        &self,
        columns: &mut [super::IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(u64, ColumnarReadReport)>> {
        context.check_cancelled()?;
        let evidence = self.evidence();
        if !evidence.unrestricted()
            || self.row_groups.len()
                != self
                    .indexed_file_batches
                    .map_or(self.source.row_groups_total, |d| d.total)
            || (!columns.is_empty() && !self.supports_integer_metadata())
        {
            return Ok(None);
        }
        if !context.memory().owns(&self.metadata)
            || !context.memory().owns(&self.source.metadata_credit)
        {
            return Err(failed("held metadata belongs to a different memory owner"));
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        let Some((rows, metadata_read_bytes)) = self.physical_count(context)? else {
            return Ok(None);
        };
        if !columns.is_empty() && !self.complete_integer_metadata(columns, rows, context)? {
            return Ok(None);
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        let report = ColumnarReadReport {
            format: self.source.format,
            table_snapshot: None,
            parquet_selected_chunks: self.source.has_column_chunks(),
            projected_columns: 0,
            available_columns: self.source.schema().fields().len(),
            physical_leaf_columns: 0,
            row_groups_total: self
                .indexed_file_batches
                .map_or(self.source.row_groups_total, |d| d.total),
            row_groups_read: 0,
            rows_decoded: 0,
            native_coverage_field_rows: 0,
            native_coverage_regions: 0,
            native_coverage_retained_bytes: 0,
            adaptive_decode: shardloom_exec::adaptive_work::AdaptiveWorkReport::default(),
            requested_prefix_rows: None,
            files: self.source.collection.files.len(),
            fingerprint_read_bytes: self.source.fingerprint_read_bytes,
            content_fingerprints: self.source.content_fingerprints.clone(),
            metadata_read_bytes,
            schema_discovery_read_bytes: 0,
            data_read_bytes: 0,
            data_read_requests: 0,
            key_filter_rows_decoded: 0,
            key_filter_rows_selected: 0,
            payload_rows_decoded: 0,
            row_groups_pruned: 0,
            payload_columns_skipped_row_groups: 0,
            selected_chunk_bytes_read: 0,
        };
        Ok(Some((rows, report)))
    }

    /// Only a provider can establish the exact count and charge the
    /// metadata it consumed. Eligibility is checked before this visit.
    fn physical_count(&self, context: &NativeExecutionContext<'_>) -> Result<Option<(u64, u64)>> {
        let mut metadata_read_bytes = self.source.metadata_read_bytes;
        let rows = if let Some(directory) = self.indexed_file_batches {
            // Only the already paid, fully validated message directory
            // can replace a count visit. Framing still owes value checks.
            if directory.coordinates != super::independent::Coordinates::Validated {
                return Ok(None);
            }
            metadata_read_bytes = metadata_read_bytes
                .checked_add(directory.bytes)
                .ok_or_else(|| failed("metadata byte count overflow"))?;
            self.total_selected_rows()
        } else if self.source.has_column_chunks() {
            count_files(
                self.source
                    .parquet_metadata()
                    .map(|metadata| metadata.metadata().as_ref()),
                context.cancellation(),
            )?
        } else if self.source.regions == super::source::RegionAccess::Stripes {
            let mut rows = 0_u64;
            for file in &self.source.files {
                context.check_cancelled()?;
                let metadata = file
                    .orc
                    .as_ref()
                    .ok_or_else(|| failed("ORC metadata owner missing"))?;
                let Some(count) = metadata.exact_number_of_rows().map_err(failed)? else {
                    return Ok(None);
                };
                rows = add_rows(rows, count)?;
            }
            rows
        } else if matches!(
            self.source.regions,
            super::source::RegionAccess::Messages(_)
        ) {
            let Some((rows, headers)) = super::ipc::count_files(&self.source.files, context)?
            else {
                return Ok(None);
            };
            metadata_read_bytes = metadata_read_bytes
                .checked_add(headers)
                .ok_or_else(|| failed("IPC metadata read byte count overflow"))?;
            rows
        } else {
            return Ok(None);
        };
        Ok(Some((rows, metadata_read_bytes)))
    }
}

pub(super) fn add_rows(rows: u64, count: u64) -> Result<u64> {
    rows.checked_add(count)
        .ok_or_else(|| failed("metadata count exceeds the unsigned 64-bit result domain"))
}

fn count_files<'a>(
    files: impl Iterator<Item = &'a ParquetMetaData>,
    cancellation: &CancellationToken,
) -> Result<u64> {
    let mut rows = 0_u64;
    for metadata in files {
        cancellation.check()?;
        rows = add_rows(rows, file_rows(metadata, cancellation)?)?;
    }
    cancellation.check()?;
    Ok(rows)
}

pub(super) fn file_rows(
    metadata: &ParquetMetaData,
    cancellation: &CancellationToken,
) -> Result<u64> {
    let declared = u64::try_from(metadata.file_metadata().num_rows())
        .map_err(|_| failed("metadata count requires a nonnegative file row count"))?;
    let mut rows = 0_u64;
    for group in metadata.row_groups() {
        cancellation.check()?;
        let count = u64::try_from(group.num_rows())
            .map_err(|_| failed("metadata count requires nonnegative row-group counts"))?;
        rows = rows
            .checked_add(count)
            .ok_or_else(|| failed("metadata row-group count overflow"))?;
    }
    if rows != declared {
        return Err(failed(
            "file and row-group counts disagree; metadata cannot prove an exact count",
        ));
    }
    cancellation.check()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::{
        file::metadata::{FileMetaData, RowGroupMetaData},
        schema::types::{SchemaDescriptor, Type},
    };
    use std::sync::Arc;

    fn metadata(declared: i64, groups: &[i64]) -> ParquetMetaData {
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("counts").build().unwrap(),
        )));
        ParquetMetaData::new(
            FileMetaData::new(1, declared, None, None, schema.clone(), None),
            groups
                .iter()
                .map(|rows| {
                    RowGroupMetaData::builder(schema.clone())
                        .set_num_rows(*rows)
                        .build()
                        .unwrap()
                })
                .collect(),
        )
    }

    #[test]
    fn metadata_count_validates_exact_u64_collection_totals_without_float_rounding() {
        let token = CancellationToken::default();
        for (total, groups) in [
            (0, vec![]),
            (17, vec![3, 0, 14]),
            ((1 << 53) + 1, vec![1 << 53, 1]),
            (i64::MAX, vec![i64::MAX]),
        ] {
            assert_eq!(
                file_rows(&metadata(total, &groups), &token).unwrap(),
                u64::try_from(total).unwrap()
            );
        }
        let files = [
            metadata(i64::MAX, &[i64::MAX]),
            metadata(i64::MAX, &[i64::MAX]),
            metadata(1, &[1]),
        ];
        assert_eq!(count_files(files.iter(), &token).unwrap(), u64::MAX);
        let extra = metadata(1, &[1]);
        assert!(
            count_files(files.iter().chain(std::iter::once(&extra)), &token)
                .unwrap_err()
                .to_string()
                .contains("unsigned 64-bit")
        );
    }

    #[test]
    fn metadata_count_rejects_negative_inconsistent_overflowing_and_cancelled_metadata() {
        let token = CancellationToken::default();
        for (total, groups) in [
            (-1, vec![]),
            (1, vec![-1, 2]),
            (9, vec![4, 4]),
            (0, vec![1]),
            (1, vec![]),
            (i64::MAX, vec![i64::MAX, i64::MAX, 2]),
        ] {
            assert!(file_rows(&metadata(total, &groups), &token).is_err());
        }
        token.cancel();
        assert!(file_rows(&metadata(0, &[]), &token).is_err());
        assert!(count_files(std::iter::empty(), &token).is_err());
    }
}

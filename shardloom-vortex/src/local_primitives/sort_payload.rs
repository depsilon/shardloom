//! Read the final sort positions from the same Vortex providers as the keys.
//! Ordinary, partitioned and streaming outputs share the selection. Only the
//! delivery window and result consumer differ.

use super::{
    Result, ShardLoomError, SortRowCandidate,
    completed_result::CompletedRows,
    logical_field_from_native_array,
    partition_file::Source,
    result_batch::{self, Rows},
    scan_plan, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_exec::live_memory::MemoryLease;
use std::{collections::BTreeMap, sync::Arc};
use vortex::{
    array::ArrayRef, buffer::Buffer, io::runtime::BlockingRuntime, layout::scan::split_by::SplitBy,
    scan::strict_sorted_buffer::StrictSortedBuffer,
};

#[cfg(unix)]
use crate::resident_session::segment_prefetch::SelectedFile;

fn failed(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "local Vortex sort output: {reason}; no fallback execution was attempted"
    ))
}

#[derive(Default)]
pub(super) struct Delivery {
    pub(super) chunks_scanned: usize,
    pub(super) requested_row_indices: usize,
    pub(super) min_selected_source_ordinal: Option<usize>,
    pub(super) max_selected_source_ordinal: Option<usize>,
}

/// A physical position may be requested more than once. Scan it once and
/// restore all destinations before exposing the first value of this window.
pub(crate) struct Batch {
    arrays: Vec<ArrayRef>,
    positions: Vec<(usize, usize)>,
    _memory: MemoryLease,
}

impl Batch {
    #[cfg(unix)]
    fn push(
        &self,
        output: &mut CompletedRows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        use super::{
            native_capacity::ReservedVec,
            native_relational_batch::{self, Table},
        };
        let mut table = Table::new(context.memory())?;
        let mut starts = ReservedVec::new(context.memory())?;
        starts.reserve(self.arrays.len())?;
        for array in &self.arrays {
            let batch = native_relational_batch::Batch::from_prepared_keys(
                array.clone(),
                ReservedVec::new(context.memory())?,
            );
            starts.values.push(table.push(batch)?.start);
        }
        let mut positions = ReservedVec::new(context.memory())?;
        positions.reserve(self.positions.len())?;
        for &(batch, offset) in &self.positions {
            let &start = starts
                .values
                .get(batch)
                .ok_or_else(|| failed("missing selected array"))?;
            positions.values.push(result_batch::add(start, offset)?);
        }
        output.push_ordered(&table, &positions.values, context)?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.sort_output_rows_constructed += self.positions.len() as u64;
            counts.sort_payload_rows_validated += self.positions.len() as u64;
        });
        Ok(())
    }

    // Only terminal diagnostic rows need scalar values. Keep physical
    // columns bound across the entire delivery, including repeated positions.
    fn fields(&self, names: &[String]) -> Result<Vec<Vec<ArrayRef>>> {
        self.arrays
            .iter()
            .map(|array| {
                names
                    .iter()
                    .map(|column| {
                        if array.dtype().is_primitive() && column == "value" {
                            Ok(array.clone())
                        } else {
                            logical_field_from_native_array(array, column)
                        }
                    })
                    .collect()
            })
            .collect()
    }

    fn value(
        &self,
        fields: &[Vec<ArrayRef>],
        row: usize,
        column: usize,
        execution: &mut vortex::array::ExecutionCtx,
    ) -> Result<result_batch::Value<'static>> {
        let &(batch, offset) = self
            .positions
            .get(row)
            .ok_or_else(|| failed("missing destination"))?;
        let array = fields
            .get(batch)
            .and_then(|fields| fields.get(column))
            .ok_or_else(|| failed("missing selected field"))?;
        #[cfg(unix)]
        return result_batch::scalar_value(array, offset, execution);
        #[cfg(not(unix))]
        {
            let _ = (array, offset, execution);
            Err(failed("native sort requires a supported resource owner"))
        }
    }
}

struct FileScan {
    #[cfg(unix)]
    file: SelectedFile,
    expressions: Arc<scan_plan::BoundScanExpressions>,
}

struct Reader<'a, 'session> {
    sources: &'a [Source<'a>],
    columns: &'a [String],
    context: &'a NativeExecutionContext<'session>,
    files: BTreeMap<usize, FileScan>,
    observed: Delivery,
    memory: MemoryLease,
}

impl<'a, 'session> Reader<'a, 'session> {
    fn new(
        sources: &'a [Source<'a>],
        columns: &'a [String],
        context: &'a NativeExecutionContext<'session>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        Ok(Self {
            sources,
            columns,
            context,
            files: BTreeMap::new(),
            observed: Delivery::default(),
            memory: context.memory().reserve(4096)?,
        })
    }

    fn prepare(&mut self, partition: usize) -> Result<()> {
        if self.files.contains_key(&partition) {
            return Ok(());
        }
        let source = self
            .sources
            .get(partition)
            .ok_or_else(|| failed("unknown source partition"))?;
        let file = source.file.as_ref();
        let bytes = (self.columns.len() as u64)
            .saturating_mul(512)
            .saturating_add(4096);
        self.memory
            .resize(self.memory.bytes().saturating_add(bytes))?;
        let expressions = if let Some((&first, scan)) = self.files.first_key_value()
            && self.sources[first].file.dtype() == file.dtype()
        {
            Arc::clone(&scan.expressions)
        } else {
            let plan = scan_plan::bound_projection(file.dtype(), self.columns.to_vec());
            Arc::new(scan_plan::BoundScanExpressions::bind(
                file.dtype(),
                &plan,
                self.context.into(),
            )?)
        };
        self.files.insert(
            partition,
            FileScan {
                #[cfg(unix)]
                file: SelectedFile::new(source.path, file, self.context)?,
                expressions,
            },
        );
        Ok(())
    }

    fn read(
        &mut self,
        positions: impl ExactSizeIterator<Item = (usize, usize)>,
        runtime: &impl BlockingRuntime,
        concurrency: usize,
    ) -> Result<Batch> {
        self.context.check_cancelled()?;
        // Source tuples, destination addresses, ordinals, indices and retained
        // per-column descriptors. Array buffers use the same session allocator.
        let count = positions.len();
        let width = (self.columns.len() as u64)
            .saturating_mul(32)
            .saturating_add(512);
        let memory = self.context.memory().reserve(
            (count as u64)
                .saturating_mul(width)
                .saturating_add(64 * 1024),
        )?;
        let mut batch = Batch {
            positions: vec![(usize::MAX, 0); count],
            arrays: Vec::new(),
            _memory: memory,
        };
        let mut ordered = positions
            .enumerate()
            .map(|(output, (partition, row))| {
                // Rank with logical ordinals first. Only the payload gather
                // can share a read across repeated occurrences of an owner.
                let owner = self
                    .sources
                    .get(partition)
                    .and_then(|source| source.payload_partition)
                    .unwrap_or(partition);
                (owner, row, output)
            })
            .collect::<Vec<_>>();
        ordered.sort_unstable();
        let mut remaining = ordered.as_slice();
        while let Some(&(partition, ..)) = remaining.first() {
            self.context.check_cancelled()?;
            let end = remaining.partition_point(|&(source, ..)| source == partition);
            let (block, rest) = remaining.split_at(end);
            self.prepare(partition)?;
            self.read_partition(partition, block, &mut batch, runtime, concurrency)?;
            remaining = rest;
        }
        Ok(batch)
    }

    fn read_partition(
        &mut self,
        partition: usize,
        positions: &[(usize, usize, usize)],
        batch: &mut Batch,
        runtime: &impl BlockingRuntime,
        concurrency: usize,
    ) -> Result<()> {
        let source = &self.sources[partition];
        let reader = &self.files[&partition];
        let mut ordinals = positions
            .iter()
            .map(|&(_, row, _)| row as u64)
            .collect::<Vec<_>>();
        ordinals.dedup();
        if ordinals
            .last()
            .is_some_and(|row| *row >= source.file.row_count())
        {
            return Err(failed("selected source ordinal exceeds the source"));
        }
        #[cfg(unix)]
        let file = reader.file.select(self.columns, &ordinals, self.context)?;
        #[cfg(not(unix))]
        let file = source.file.as_ref();
        #[cfg(unix)]
        let observation = {
            let mut observation = super::native_file_scan_evidence::Observation::file_bound(
                file,
                reader.expressions.projection.as_ref(),
                reader.expressions.filter.as_ref(),
                shardloom_core::native_file_scan::NativeFileScanRoute::SortPayload,
                self.context,
            )?;
            observation.output_columns(self.columns)?;
            observation
        };
        let unique = ordinals.len();
        let scan = selected_scan(file, ordinals, concurrency, WINDOW)?;
        let scan = reader.expressions.apply(scan);
        let mut cursor = 0;
        let mut rows = 0;
        let mut iter = scan.into_array_iter(runtime).map_err(vortex_error)?;
        loop {
            self.context.check_cancelled()?;
            let Some(array) = iter.next() else { break };
            self.context.check_cancelled()?;
            let array = array.map_err(vortex_error)?;
            self.observed.chunks_scanned = result_batch::add(self.observed.chunks_scanned, 1)?;
            if array.is_empty() {
                continue;
            }
            rows = result_batch::add(rows, array.len())?;
            if rows > unique {
                return Err(failed("selected read returned extra rows"));
            }
            let index = batch.arrays.len();
            let length = array.len();
            batch.arrays.push(array);
            for offset in 0..length {
                let ordinal = positions
                    .get(cursor)
                    .ok_or_else(|| failed("missing source position"))?
                    .1;
                while let Some(&(_, row, output)) = positions.get(cursor)
                    && row == ordinal
                {
                    batch.positions[output] = (index, offset);
                    cursor += 1;
                }
            }
        }
        if rows != unique || cursor != positions.len() {
            return Err(failed("selected read did not return every source ordinal"));
        }
        #[cfg(unix)]
        observation.complete_path(source.path, self.context, rows as u64, 1, 0, 0)?;
        let observed = &mut self.observed;
        observed.requested_row_indices = result_batch::add(observed.requested_row_indices, unique)?;
        let first = positions[0].1;
        observed.min_selected_source_ordinal = Some(
            observed
                .min_selected_source_ordinal
                .map_or(first, |old| old.min(first)),
        );
        observed.max_selected_source_ordinal = observed
            .max_selected_source_ordinal
            .max(Some(positions[positions.len() - 1].1));
        Ok(())
    }
}

const WINDOW: usize = 512;

/// Keep selected positions strict and ordered for both ranking consumers.
pub(super) fn selected_scan(
    file: &vortex::file::VortexFile,
    ordinals: impl IntoIterator<Item = u64>,
    concurrency: usize,
    page_rows: usize,
) -> Result<vortex::layout::scan::scan_builder::ScanBuilder<ArrayRef>> {
    let indices = StrictSortedBuffer::try_new(Buffer::from_iter(ordinals)).map_err(vortex_error)?;
    Ok(file
        .scan()
        .map_err(vortex_error)?
        .with_ordered(true)
        .with_row_indices(indices)
        .with_split_by(SplitBy::RowCount(page_rows))
        .with_concurrency(concurrency))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn deliver(
    sources: &[Source<'_>],
    columns: &[String],
    selected: &[&SortRowCandidate],
    runtime: &impl BlockingRuntime,
    concurrency: usize,
    context: &NativeExecutionContext<'_>,
    output: Option<&mut CompletedRows<'_>>,
) -> Result<(Rows, Delivery)> {
    use vortex::array::VortexSessionExecute as _;
    let mut reader = Reader::new(sources, columns, context)?;
    let position = |candidate: &&SortRowCandidate| {
        (candidate.source_partition_index, candidate.source_ordinal)
    };
    let rows = match output {
        #[cfg(unix)]
        Some(output) => {
            if selected.is_empty() {
                output.push_empty_native(columns, context)?;
            }
            let window = if output.is_streaming() {
                WINDOW
            } else {
                selected.len().max(1)
            };
            for selected_rows in selected.chunks(window) {
                let batch = reader.read(selected_rows.iter().map(position), runtime, 1)?;
                batch.push(output, context)?;
            }
            if output.is_streaming() {
                output.finish_stream()?;
            }
            Rows::streamed(selected.len())
        }
        #[cfg(not(unix))]
        Some(_) => return Err(failed("native sort requires a supported resource owner")),
        None => {
            let batch = reader.read(selected.iter().map(position), runtime, concurrency)?;
            let fields = batch.fields(columns)?;
            let mut execution = context.native_session().create_execution_ctx();
            Rows::from_fn(None, columns, selected.len(), |row, column| {
                batch.value(&fields, row, column, &mut execution)
            })?
        }
    };
    Ok((rows, reader.observed))
}

/// Keep the actual provider arrays alive across the test's context boundary.
#[cfg(all(test, unix))]
pub(crate) fn inspect_selected_sort_rows(
    path: &std::path::Path,
    columns: &[String],
    ordinals: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<(Batch, serde_json::Value)> {
    use vortex::array::VortexSessionExecute as _;
    context.check_cancelled()?;
    let file = context
        .runtime()
        .block_on(context.open_local_file(path))
        .map_err(vortex_error)?;
    let uri = super::DatasetUri::new(path.display().to_string())?;
    let sources = [Source {
        uri: &uri,
        path,
        file: std::borrow::Cow::Owned(file),
        payload_partition: None,
    }];
    let mut reader = Reader::new(&sources, columns, context)?;
    let batch = reader.read(ordinals.iter().map(|&row| (0, row)), context.runtime(), 1)?;
    let mut execution = context.native_session().create_execution_ctx();
    let fields = batch.fields(columns)?;
    let rows = (0..ordinals.len())
        .map(|row| {
            (0..columns.len())
                .map(|column| {
                    batch
                        .value(&fields, row, column, &mut execution)?
                        .into_json()
                })
                .collect::<Result<Vec<_>>>()
                .map(serde_json::Value::Array)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((batch, serde_json::Value::Array(rows)))
}

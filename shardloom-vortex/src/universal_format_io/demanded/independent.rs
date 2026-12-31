//! Physical readers supply immutable units. Only the range controller
//! chooses worker width or schedules work over those units.
use super::{
    Arc, CancellationToken, NativeExecutionContext, PreparedColumnarSource, ResidentVortexSession,
    Result, SourceGroup, failed, ipc,
};
use crate::native_work_sizing::ReaderCost;
use arrow_ipc::Block;
use std::mem::size_of;

#[path = "record_ranges.rs"]
mod records;

pub(crate) struct IndependentRead {
    pub(crate) source: Arc<PreparedColumnarSource>,
    pub(crate) workspace: ReaderCost,
}

/// An execution-time index is billed by its requesting operator. A
/// directory retained at binding is billed with the source declaration
/// and can supply the same range estimates on each execution.
#[derive(Clone, Copy)]
pub(super) struct BatchDirectory {
    pub(super) total: usize,
    pub(super) bytes: u64,
    workspace: Option<u64>,
}

impl From<usize> for BatchDirectory {
    fn from(total: usize) -> Self {
        Self {
            total,
            bytes: 0,
            workspace: None,
        }
    }
}

impl PreparedColumnarSource {
    /// Never interpret an unopened directory as an empty source.
    pub(crate) fn bound_extent(&self) -> Option<u64> {
        (self.has_bound_regions() || self.indexed_file_batches.is_some())
            .then(|| self.total_selected_rows())
    }

    /// Only a held, complete physical directory proves how many rows an
    /// unfiltered stream must deliver. Missing IPC message lengths, table
    /// deletes, a prefix or a selected subset must never become zero rows.
    /// The binding loop already checked cumulative offsets for overflow.
    pub(crate) fn complete_output_rows(&self) -> Option<usize> {
        let [file] = self.source.files.as_slice() else {
            return None;
        };
        if self.max_rows.is_some() || self.source.table.is_some() {
            return None;
        }
        let total = self
            .row_groups
            .last()
            .map_or(Some(0), |group| group.first_row.checked_add(group.rows))?;
        let regions = if let Some(directory) = self.indexed_file_batches {
            directory.total
        } else {
            // Parquet has a separate file count. The ORC provider checks the
            // stripe sum when it constructs its footer. A missing ORC count
            // cannot justify a positive delivery window.
            let declared = if let Some(meta) = &file.parquet {
                u64::try_from(meta.metadata().file_metadata().num_rows()).ok()?
            } else {
                file.orc.as_ref()?.number_of_rows()
            };
            if declared != total {
                return None;
            }
            self.source.row_groups_total
        };
        (self.row_groups.len() == regions)
            .then(|| usize::try_from(total).ok())
            .flatten()
    }

    /// Ordered replay needs complete coordinates, including a global
    /// origin for every batch. A sample or a table snapshot cannot supply
    /// the same completion evidence as an unrestricted physical source.
    pub(crate) fn supports_ordered_replay(&self) -> bool {
        self.max_rows.is_none()
            && self.source.table.is_none()
            && (self.has_bound_regions() || self.indexed_group_count().is_some())
    }

    pub(super) fn independent_group_count(&self) -> Option<usize> {
        if self.max_rows.is_some() || self.indexed_file_batches.is_some() {
            return None;
        }
        if self.has_bound_regions() {
            return Some(self.row_groups.len()).filter(|&n| n > 1);
        }
        self.indexed_group_count().filter(|&n| n > 1)
    }

    fn indexed_group_count(&self) -> Option<usize> {
        let source = &self.source;
        let super::source::RegionAccess::Messages(count) = source.regions else {
            return None;
        };
        if count == 0 || source.table.is_some() {
            return None;
        }
        // The directory uses physical root ordinals. Virtual columns and
        // per-file remappings continue through the ordinary alignment path.
        if source.files.iter().any(|file| {
            let local = file.schema.fields();
            let fields = source.schema.fields();
            local.len() != fields.len()
                || local
                    .iter()
                    .zip(fields)
                    .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
        }) {
            return None;
        }
        Some(count)
    }

    /// Only a complete static demand can hold row coordinates. Unknown
    /// sources remain replayable. Read headers once even if the consumer
    /// subsequently declines the rewrite on its own memory estimate.
    pub(crate) fn hold_complete_extent(
        self: &mut Arc<Self>,
        session: &ResidentVortexSession,
        cancellation: &CancellationToken,
    ) -> Result<Option<u64>> {
        if self.max_rows.is_some() {
            return Ok(None);
        }
        if let Some(rows) = self.bound_extent() {
            return Ok(Some(rows));
        }
        let Some(count) = self.indexed_group_count() else {
            return Ok(None);
        };
        let Some(source) = Arc::get_mut(self) else {
            return Ok(None);
        };
        session.with_native_execution_context(cancellation, |context| {
            if !context.memory().owns(&source.metadata) {
                return Err(failed("held directory changed its memory owner"));
            }
            let bytes = group_bytes(count)?;
            let Some(mut credit) = context.memory().try_reserve(bytes)? else {
                return Ok(None);
            };
            let mut bytes = 0;
            let mut workspace = if count > 1 && context.cpu_lanes() > 1 {
                ipc::range_workspace(&source.source.files, context)?
            } else {
                None
            };
            let groups = if let Some(estimate) = &mut workspace {
                let Some(groups) = source.range_groups(count, context, estimate, &mut bytes)?
                else {
                    return Ok(None);
                };
                groups
            } else {
                source.indexed_groups(
                    count,
                    ipc::Directory::Rows,
                    context,
                    |_, _| Ok(()),
                    &mut bytes,
                )?
            };
            source.metadata.absorb(&mut credit)?;
            source.row_groups = groups;
            source.indexed_file_batches = Some(BatchDirectory {
                total: count,
                bytes,
                workspace,
            });
            Ok(Some(source.total_selected_rows()))
        })
    }

    pub(super) fn indexed_groups(
        &self,
        count: usize,
        directory: ipc::Directory<'_>,
        context: &NativeExecutionContext<'_>,
        mut inspect: impl FnMut(&Block, &[u64]) -> Result<()>,
        directory_bytes: &mut u64,
    ) -> Result<Vec<SourceGroup>> {
        let mut groups = Vec::new();
        groups.try_reserve_exact(count).map_err(failed)?;
        self.source
            .validate_generation_controlled(context.cancellation())?;
        let (_, bytes) = ipc::visit_directories(
            &self.source.files,
            context,
            directory,
            |group, block, sizes| {
                if groups.len() >= count {
                    return Err(failed("IPC directory exceeds its admitted batch count"));
                }
                inspect(block, sizes)?;
                groups.push(group);
                Ok(())
            },
        )?;
        self.source
            .validate_generation_controlled(context.cancellation())?;
        if groups.len() != count {
            return Err(failed("incomplete IPC directory"));
        }
        *directory_bytes = bytes;
        Ok(groups)
    }

    pub(crate) fn independent_read(
        self: &Arc<Self>,
        context: &NativeExecutionContext<'_>,
        directory_bytes: &mut u64,
        can_open: impl FnOnce(usize, u64) -> bool,
    ) -> Result<Option<IndependentRead>> {
        context.check_cancelled()?;
        *directory_bytes = 0;
        if let Some(directory) = self.indexed_file_batches {
            if !context.memory().owns(&self.metadata) {
                return Err(failed("independent input changed its memory owner"));
            }
            return Ok(directory.workspace.map(|workspace| IndependentRead {
                source: Arc::clone(self),
                workspace: workspace.into(),
            }));
        }
        if self.source.regions == super::source::RegionAccess::Records {
            return self.record_ranges(context, directory_bytes, can_open);
        }
        let Some(count) = self.independent_group_count() else {
            return Ok(None);
        };
        if !context.memory().owns(&self.metadata) {
            return Err(failed("independent input changed its memory owner"));
        }
        if self.has_bound_regions() {
            // These files already have an immutable directory after pruning.
            let workspace = self.bound_workspace(context)?;
            return Ok(Some(IndependentRead {
                source: Arc::clone(self),
                workspace,
            }));
        }
        // No coordinates are inferred from a footer. Reject an unproductive
        // directory before opening it. Reserve the projected declaration
        // and the exact number of additional group slots together.
        let Some(mut workspace) = ipc::range_workspace(&self.source.files, context)? else {
            return Ok(None);
        };
        let bytes = group_bytes(count)?
            .checked_add(self.metadata.bytes())
            .ok_or_else(|| failed("independent input metadata overflow"))?;
        let Ok(metadata) = context.memory().reserve(bytes) else {
            return Ok(None);
        };
        // Opening a directory has an IO cost. Ask the same range owner
        // for a preliminary grant with this directory already charged.
        if !can_open(count, workspace) {
            return Ok(None);
        }
        let Some(row_groups) =
            self.range_groups(count, context, &mut workspace, directory_bytes)?
        else {
            return Ok(None);
        };
        Ok(Some(IndependentRead {
            source: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection: self.projection.clone(),
                row_groups,
                indexed_file_batches: Some(count.into()),
                max_rows: None,
                metadata,
                region_selection: self.region_selection,
                prefer_dictionary_on_miss: false,
            }),
            workspace: workspace.into(),
        }))
    }

    /// A bound cursor can lend decoded batches without opening the same
    /// region twice. Use exactly the physical range owner's memory estimate.
    pub(crate) fn bound_workspace(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ReaderCost> {
        context.check_cancelled()?;
        if !self.has_bound_regions() || !context.memory().owns(&self.metadata) {
            return Err(failed("bound input changed its directory or memory owner"));
        }
        if self.source.has_column_chunks() {
            super::batch_work::column_chunks(self, context.cancellation())
        } else {
            super::orc::range_workspace(self, context.cancellation())
        }
    }

    fn range_groups(
        &self,
        count: usize,
        context: &NativeExecutionContext<'_>,
        workspace: &mut u64,
        directory_bytes: &mut u64,
    ) -> Result<Option<Vec<SourceGroup>>> {
        let width = self.source.schema.fields().len();
        let Some(bytes) = width.checked_mul(size_of::<u64>()) else {
            return Ok(None);
        };
        let Ok(_credit) = context.memory().reserve(bytes as u64) else {
            return Ok(None);
        };
        let mut sizes = Vec::new();
        if sizes.try_reserve_exact(width).is_err() || sizes.capacity() > width {
            return Ok(None);
        }
        sizes.resize(width, 0);
        self.indexed_groups(
            count,
            ipc::Directory::Ranges {
                sizes: &mut sizes,
                roots: &self.projection,
                workspace,
            },
            context,
            |_, _| Ok(()),
            directory_bytes,
        )
        .map(Some)
    }
}

fn group_bytes(count: usize) -> Result<u64> {
    count
        .checked_mul(size_of::<SourceGroup>())
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| failed("independent input metadata overflow"))
}

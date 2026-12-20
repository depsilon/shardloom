//! Physical readers supply immutable units. Only the range controller
//! chooses worker width or schedules work over those units.
use super::{
    Arc, NativeExecutionContext, PreparedColumnarSource, Result, SourceGroup, failed, ipc,
};
use arrow_ipc::Block;
use std::mem::size_of;

#[path = "record_ranges.rs"]
mod records;

pub(crate) struct IndependentRead {
    pub(crate) source: Arc<PreparedColumnarSource>,
    pub(crate) workspace: u64,
}

impl PreparedColumnarSource {
    pub(super) fn independent_group_count(&self) -> Option<usize> {
        if self.max_rows.is_some() {
            return None;
        }
        let source = &self.source;
        if self.has_bound_regions() {
            return Some(self.row_groups.len()).filter(|&n| n > 1);
        }
        if source.format != "arrow-ipc" || source.table.is_some() {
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
        ipc::file_batch_count(&source.files).filter(|&n| n > 1)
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
        if matches!(self.source.format, "avro" | "csv" | "tsv") {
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
            let workspace = if self.is_parquet() {
                self.max_selected_row_group_workspace_estimate()
            } else {
                super::orc::range_workspace(self, context.cancellation())?
            };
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
        let bytes = count
            .checked_mul(size_of::<SourceGroup>())
            .and_then(|n| u64::try_from(n).ok())
            .and_then(|n| n.checked_add(self.metadata.bytes()))
            .ok_or_else(|| failed("independent input metadata overflow"))?;
        let Ok(metadata) = context.memory().reserve(bytes) else {
            return Ok(None);
        };
        // Opening a directory has an IO cost. Ask the same range owner
        // for a preliminary grant with this directory already charged.
        if !can_open(count, workspace) {
            return Ok(None);
        }
        let row_groups = {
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
                    workspace: &mut workspace,
                },
                context,
                |_, _| Ok(()),
                directory_bytes,
            )?
        };
        Ok(Some(IndependentRead {
            source: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection: self.projection.clone(),
                row_groups,
                indexed_file_batches: Some(count),
                max_rows: None,
                metadata,
                region_selection: self.region_selection,
            }),
            workspace,
        }))
    }
}

//! Join completed native fields to newly decoded fields by original coordinates.
//! The selected-column decoder and native intake remain the only realization path.

use super::parquet_decoder::{Decoder, Read};
use super::{
    Arc, ColumnarReader, NativeExecutionContext, PreparedColumnarSource, ResidentMemorySource,
    ResidentVortexSession, Result, SourceGroup, batch_work, failed,
};
use crate::resident_memory_source::{ColumnarIntake, DetachedColumnarBatch};
use crate::resident_session::columnar_coverage::{Acquisition, Region, Ticket};
use vortex::array::ArrayRef;

impl PreparedColumnarSource {
    pub(crate) fn prefers_dictionary(&self) -> bool {
        self.prefer_dictionary_on_miss
    }

    /// The grouping consumer can use one physical dictionary alongside
    /// integer fields. Only the projected columns participate in the proof.
    pub(crate) fn prefer_dictionary_on_miss(self: &mut Arc<Self>) {
        if let Some(prepared) = Arc::get_mut(self)
            && prepared.source.can_realize_columns()
            && prepared.max_rows.is_none()
            && let Some(metadata) = prepared.source.parquet_file(0).encoded_metadata
            && {
                let schema = metadata.schema();
                let mut other = prepared
                    .projection
                    .iter()
                    .map(|&column| schema.field(column).data_type())
                    .filter(|ty| !ty.is_integer());
                matches!(
                    (other.next(), other.next()),
                    (Some(arrow_schema::DataType::Dictionary(..)), None)
                )
            }
        {
            prepared.prefer_dictionary_on_miss = true;
        }
    }
}

impl super::LocalColumnarSource {
    fn can_realize_columns(&self) -> bool {
        self.physical_parquet && self.files.len() == 1 && self.collection.is_single_file()
    }

    /// Realize and validate selected columns through the ordinary native reader.
    /// Complete eligible regions may remain in this session's bounded optional
    /// coverage. Retention can decline or be reclaimed; this writes no artifact
    /// and does not promise reuse in another session. The report counts actual
    /// reads, decodes and prior completed coverage consumed by this call.
    ///
    /// # Errors
    /// Requires one local Parquet file and nonempty valid column demand. Rejects
    /// foreign memory ownership, source changes, cancellation, decode failures
    /// and mandatory memory refusal using the ordinary reader diagnostics.
    pub fn realize_native_columns(
        self: &Arc<Self>,
        session: &ResidentVortexSession,
        columns: &[shardloom_core::ColumnRef],
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<super::ColumnarReadReport> {
        if !self.can_realize_columns() {
            return Err(failed(
                "resident column realization requires one local Parquet file",
            ));
        }
        session.with_native_execution_context(cancellation, |context| {
            let _demand_credit = crate::native_payload_schema::reserve_names(
                context.memory(),
                columns.len(),
                |index| columns[index].as_str(),
            )?;
            let demand = super::SourceDemand {
                projection: super::ProjectionRequest::Columns(columns.to_vec()),
                ..super::SourceDemand::default()
            };
            let prepared = self.prepare(&demand, session, cancellation)?;
            let mut reader = prepared.open(context)?;
            while let Some(source) = reader.next_native(session, context)? {
                drop(source);
            }
            self.validate_generation_controlled(cancellation)?;
            reader.report()
        })
    }
}

pub(super) struct ReaderCoverage {
    acquired: Acquisition,
    ticket: Option<Ticket>,
    region: Region,
    expected_rows: u64,
    emitted_rows: u64,
}

impl ReaderCoverage {
    fn acquire(
        prepared: &PreparedColumnarSource,
        group: SourceGroup,
        remaining: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Option<Self> {
        if !prepared.source.can_realize_columns() {
            return None;
        }
        let (store, operation) = context.columnar_coverage()?;
        let schema = prepared.source.schema();
        // A Boolean can be freshly decoded alongside a held key. Its
        // presence never authorizes a new retained record.
        let mut read_only = false;
        for &field in &prepared.projection {
            let field = schema.field(field);
            if !ResidentMemorySource::coverage_field(field) {
                if !field.metadata().is_empty()
                    || !matches!(field.data_type(), arrow_schema::DataType::Boolean)
                {
                    return None;
                }
                read_only = true;
            }
        }
        if read_only && store.retained_bytes()? == 0 {
            return None;
        }
        let identity = &prepared.source.files[group.file].identity;
        let region = Region {
            index: group.index,
            first_row: group.first_row,
            rows: group.rows,
        };
        let acquired = store.acquire(identity, region, &prepared.projection, operation)?;
        // Keep complete and partial hits. When every field is missing,
        // avoid expanding a dictionary solely for speculative publication.
        if (read_only || prepared.prefer_dictionary_on_miss)
            && acquired.missing.len() == prepared.projection.len()
        {
            return None;
        }
        let expected_rows = group.rows.min(remaining);
        let coverage = Self {
            acquired,
            ticket: None,
            region,
            expected_rows,
            emitted_rows: 0,
        };
        if coverage.hit_fields() > 0 {
            // A narrow request can intersect a wide retained record. Decline
            // reuse before opening a decoder when even the known wrappers
            // would exhaust the current grant. New intake and actual delivery
            // retain their own mandatory reservations.
            let names = |fields: &[usize]| {
                crate::native_payload_schema::names_bytes(fields.len(), |i| {
                    schema.field(fields[i]).name().as_str()
                })
                .ok()
            };
            let missed = coverage.missing();
            let intake = if missed.is_empty() { 0 } else { names(missed)? };
            let extra = coverage
                .composition_metadata(
                    region.first_row,
                    region.first_row.checked_add(expected_rows)?,
                    Some(intake),
                )
                .ok()?;
            let needed = names(&prepared.projection)?
                .checked_add(extra)?
                .checked_add(intake)?;
            let grant = context.memory().snapshot();
            if needed > grant.limit_bytes.saturating_sub(grant.reserved_bytes) {
                return None;
            }
        }
        Some(coverage)
    }

    // A sparse pass may consume keys, but it must never reserve a complete
    // publication ticket. Wait for the actual unfiltered decoder decision.
    fn start_publication(
        &mut self,
        prepared: &PreparedColumnarSource,
        context: &NativeExecutionContext<'_>,
    ) {
        if self.expected_rows == self.region.rows
            && !self.acquired.missing.is_empty()
            && let Some((store, operation)) = context.columnar_coverage()
            && fits_record(
                prepared,
                &self.acquired.missing,
                self.region.rows,
                store.retention_limit(),
            )
        {
            self.ticket = store.begin(
                &prepared.source.files[0].identity,
                self.region,
                &self.acquired.missing,
                operation,
            );
        }
    }
    pub(super) fn missing(&self) -> &[usize] {
        &self.acquired.missing
    }

    pub(super) fn hit_fields(&self) -> usize {
        self.acquired.hits.len() - self.acquired.missing.len()
    }

    /// Reuse the private intake's allocation bound only for a complete
    /// one-record delivery. Partial projections or row slices can pin
    /// much more storage than the visible fields of this batch.
    fn complete_fragment(&self, first_row: u64, rows: usize) -> Option<&DetachedColumnarBatch> {
        let hits = &self.acquired.hits;
        let hit = hits.first()?.as_ref()?;
        if hit.charged_fields != hits.len() as u64 {
            return None;
        }
        let fragments = &hit.coverage.fragments;
        let index = fragments
            .binary_search_by_key(&first_row, |f| f.first_row)
            .ok()?;
        let batch = &fragments[index].batch;
        (batch.rows() == rows && batch.columns() == hits.len()).then_some(batch)
    }

    fn compose(
        &self,
        prepared: &PreparedColumnarSource,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        first_row: u64,
        rows: usize,
        newly_read: Option<&ResidentMemorySource>,
    ) -> Result<Option<ResidentMemorySource>> {
        let end = first_row
            .checked_add(rows as u64)
            .ok_or_else(|| failed("coverage row extent overflow"))?;
        let metadata_bytes = self.composition_metadata(
            first_row,
            end,
            newly_read.map(ResidentMemorySource::columnar_metadata_bytes),
        )?;
        let schema = prepared.source.schema();
        let names = prepared
            .projection
            .iter()
            .map(|&index| schema.field(index).name().as_str())
            .collect::<Vec<_>>();
        let bytes = ResidentMemorySource::composition_bytes(&names, metadata_bytes)?;
        let credit = if self.hit_fields() == 0 {
            let Some(credit) = context.memory().try_reserve(bytes)? else {
                return Ok(None);
            };
            credit
        } else {
            context.memory().reserve(bytes)?
        };
        ResidentMemorySource::from_columnar_coverage(
            session,
            context,
            &names,
            rows,
            credit,
            match newly_read {
                Some(source) if self.hit_fields() == 0 => ColumnarIntake::Complete(source),
                None => self
                    .complete_fragment(first_row, rows)
                    .map_or(ColumnarIntake::Fragments(None), ColumnarIntake::Retained),
                Some(_) => ColumnarIntake::Fragments(newly_read),
            },
            |metadata| {
                let mut columns = Vec::with_capacity(names.len());
                let mut missing_position = 0;
                for hit in &self.acquired.hits {
                    context.check_cancelled()?;
                    let chunks = if let Some(hit) = hit {
                        covered_chunks(hit, first_row, end)?
                    } else {
                        let source = newly_read.ok_or_else(|| {
                            failed("native column coverage requires a missing field")
                        })?;
                        let field = source
                            .batch_array(context)?
                            .slots()
                            .get(missing_position + 1)
                            .and_then(Option::as_ref)
                            .ok_or_else(|| failed("native intake omitted a missing field"))?;
                        missing_position += 1;
                        vec![field.clone()]
                    };
                    columns.push(ResidentMemorySource::retain_columnar_fragments(
                        chunks, metadata,
                    )?);
                }
                Ok(columns)
            },
        )
        .map(Some)
    }

    fn composition_metadata(
        &self,
        first_row: u64,
        end: u64,
        new_metadata: Option<u64>,
    ) -> Result<u64> {
        // Schema credit already includes every column and any variadic
        // handles. Reserve it once per input batch, while each delivered
        // fragment still needs independent wrapper and slice credit.
        let mut bytes = 0_u64;
        let mut add = |source_metadata: u64, fields: u64| -> Result<()> {
            bytes = source_metadata
                .checked_mul(4)
                .and_then(|value| value.checked_add(fields.checked_mul(4096)?))
                .and_then(|value| bytes.checked_add(value))
                .ok_or_else(|| failed("coverage composition metadata overflow"))?;
            Ok(())
        };
        if !self.acquired.missing.is_empty() {
            add(
                new_metadata.ok_or_else(|| failed("missing coverage intake"))?,
                self.acquired.missing.len() as u64,
            )?;
        }
        for hit in self
            .acquired
            .hits
            .iter()
            .flatten()
            .filter(|hit| hit.charged_fields != 0)
        {
            for fragment in &hit.coverage.fragments {
                if fragment.first_row < end
                    && fragment.first_row + fragment.batch.rows() as u64 > first_row
                {
                    add(fragment.batch.metadata_bytes(), hit.charged_fields)?;
                }
            }
        }
        Ok(bytes)
    }
}

fn covered_chunks(
    hit: &crate::resident_session::columnar_coverage::Hit,
    first_row: u64,
    end: u64,
) -> Result<Vec<ArrayRef>> {
    let mut chunks = Vec::new();
    let count = hit
        .coverage
        .fragments
        .iter()
        .filter(|fragment| {
            fragment.first_row < end
                && fragment
                    .first_row
                    .saturating_add(fragment.batch.rows() as u64)
                    > first_row
        })
        .count();
    chunks.try_reserve_exact(count).map_err(failed)?;
    if chunks.capacity() > count {
        return Err(failed(
            "native coverage fragment vector exceeded its credit",
        ));
    }
    let mut covered = first_row;
    for fragment in &hit.coverage.fragments {
        let fragment_end = fragment
            .first_row
            .checked_add(fragment.batch.rows() as u64)
            .ok_or_else(|| failed("coverage fragment extent overflow"))?;
        let start = first_row.max(fragment.first_row);
        let stop = end.min(fragment_end);
        if start >= stop {
            continue;
        }
        if start != covered {
            return Err(failed("native column coverage has a row gap"));
        }
        let range = usize::try_from(start - fragment.first_row).map_err(failed)?
            ..usize::try_from(stop - fragment.first_row).map_err(failed)?;
        chunks.push(
            fragment
                .batch
                .column(hit.field)?
                .slice(range)
                .map_err(failed)?,
        );
        covered = stop;
    }
    if covered != end {
        return Err(failed("native column coverage omitted demanded rows"));
    }
    Ok(chunks)
}

/// The optional store publishes only complete regions. Even a successful
/// append can evict a useful completed field before a later fragment fails.
/// Count the minimum payload for the missing fields, leaving metadata,
/// validity, variable buffers and actual final capacity to the store.
fn fits_record(
    prepared: &PreparedColumnarSource,
    missing: &[usize],
    rows: u64,
    limit: u64,
) -> bool {
    let schema = prepared.source.schema();
    let mut remaining = limit;
    for &field in missing {
        let field = schema.field(field);
        if !ResidentMemorySource::coverage_field(field) {
            return false;
        }
        let width = field.data_type().primitive_width().unwrap_or(0) as u64;
        let Some(next) = rows
            .checked_mul(width)
            .and_then(|bytes| remaining.checked_sub(bytes))
        else {
            return false;
        };
        remaining = next;
    }
    true
}

impl ColumnarReader {
    fn next_selected_group(&mut self) -> Option<SourceGroup> {
        let logical_schema = self.prepared.source.schema();
        while self.next_group < self.end_group {
            let Some(&group) = self.prepared.row_groups.get(self.next_group) else {
                break;
            };
            let file = self.prepared.source.parquet_file(group.file);
            if let Some((pred, _)) = &self.mandatory_predicate
                && super::statistics::excluded(
                    file.metadata,
                    group.index,
                    pred,
                    &logical_schema,
                    super::statistics::Mapping::File(file.partitions),
                )
            {
                self.row_groups_pruned += 1;
                self.next_group += 1;
                continue;
            }
            if let Some(pred) = &self.runtime_predicate
                && super::statistics::excluded(
                    file.metadata,
                    group.index,
                    pred,
                    &logical_schema,
                    super::statistics::Mapping::File(file.partitions),
                )
            {
                self.row_groups_pruned += 1;
                self.next_group += 1;
                continue;
            }
            return Some(group);
        }
        None
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn next_parquet_native(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<super::OwnedSourceBatch>> {
        loop {
            context.check_cancelled()?;
            if let Some((index, _)) = &self.input {
                let identity = self.prepared.source.parquet_file(*index).identity;
                if let Err(error) = identity.validate() {
                    if let Some((store, _)) = context.columnar_coverage() {
                        store.invalidate(identity);
                    }
                    return Err(error);
                }
            }
            if let Some((source, first_row)) = self.next_covered(session, context)? {
                return Ok(Some(super::OwnedSourceBatch::contiguous(source, first_row)));
            }
            if let Some(active) = &mut self.active {
                if active.staged.is_some() && self.coverage.is_some() {
                    return Err(failed(
                        "staged payload cannot publish complete column coverage",
                    ));
                }
                if let Some((batch, selection)) = active.next(&mut self.sizing, context)? {
                    let first_row = selection.first_row();
                    if let Some(staged) = active.staged.as_mut() {
                        let rows = batch.num_rows();
                        self.rows = self
                            .rows
                            .checked_add(rows as u64)
                            .ok_or_else(|| failed("source row count overflow"))?;
                        self.payload_rows_decoded = self
                            .payload_rows_decoded
                            .checked_add(rows as u64)
                            .ok_or_else(|| failed("payload decoded row count overflow"))?;
                        self.served_rows = self
                            .served_rows
                            .checked_add(rows as u64)
                            .ok_or_else(|| failed("served source rows overflow"))?;
                        let payload_source = ResidentMemorySource::from_local_arrow_with_ownership(
                            session,
                            batch,
                            context,
                            crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ControlledParquet,
                        )?;
                        let source =
                            staged.compose_batch(&payload_source, rows, session, context)?;
                        return Ok(Some(super::OwnedSourceBatch {
                            source,
                            selection,
                            filter_status: staged.filter_satisfaction,
                        }));
                    }
                    let rows = batch.num_rows();
                    self.rows = self
                        .rows
                        .checked_add(rows as u64)
                        .ok_or_else(|| failed("source row count overflow"))?;
                    let source = if let Some(alignment) = active.wrapped_alignment.as_ref() {
                        let aligned = super::generic::schema::align(
                            crate::universal_format_io::owned_batch::OwnedBatch::from(batch),
                            std::sync::Arc::clone(&alignment.target.schema),
                            &self.prepared.source.collection.files[alignment.file_index].partitions,
                            context.memory(),
                            super::generic::schema::Handoff::PrivateParquet,
                        )?;
                        let (aligned, owner) = aligned.into_parts();
                        let source = self.accept_decoded(aligned, first_row, session, context)?;
                        drop(owner);
                        source
                    } else {
                        self.accept_decoded(batch, first_row, session, context)?
                    };
                    return Ok(Some(super::OwnedSourceBatch {
                        source,
                        selection,
                        filter_status: super::SourceFilterSatisfaction::default(),
                    }));
                }
                self.active.take();
            }
            if let Some(coverage) = self.coverage.take() {
                if coverage.emitted_rows != coverage.expected_rows
                    || coverage.expected_rows > coverage.region.rows
                {
                    return Err(failed(
                        "native coverage did not complete its admitted extent",
                    ));
                }
                if let Some(ticket) = coverage.ticket
                    && let Some((store, _)) = context.columnar_coverage()
                {
                    store.validate(ticket);
                }
            }
            if let Some((store, _)) = context.columnar_coverage() {
                self.coverage_retained_bytes = self.coverage_retained_bytes.max(
                    store
                        .retained_bytes()
                        .ok_or_else(|| failed("native coverage accounting lock is poisoned"))?,
                );
            }
            let Some(group) = self.next_selected_group() else {
                self.input.take();
                return Ok(None);
            };
            let file = self.prepared.source.parquet_file(group.file);
            if self
                .input
                .as_ref()
                .is_none_or(|(index, _)| *index != group.file)
            {
                self.input.take();
                self.input = Some((
                    group.file,
                    context.local_source_reader(
                        Arc::clone(file.identity),
                        Arc::clone(&self.metrics),
                    )?,
                ));
            }
            let remaining = self
                .prepared
                .max_rows
                .map_or(u64::MAX, |limit| limit.saturating_sub(self.served_rows));
            let mut coverage = ReaderCoverage::acquire(&self.prepared, group, remaining, context);
            // A complete earlier region can serve the selected rows without
            // I/O. Partial and cold regions use the same sparse decoder. A
            // sparse batch must never publish as a complete field.
            if self.ranked_positions.is_some()
                && coverage
                    .as_ref()
                    .is_some_and(|c| !c.acquired.missing.is_empty())
            {
                coverage = None;
            }
            let hit_fields = coverage.as_ref().map_or(0, ReaderCoverage::hit_fields);
            let all_covered = coverage
                .as_ref()
                .is_some_and(|cov| cov.acquired.missing.is_empty());
            if !all_covered
                && !self.early_filter_disabled
                && let Some(early_plan) = super::early_filter::plan(
                    &self.prepared,
                    file,
                    group.rows,
                    self.mandatory_predicate
                        .as_ref()
                        .map(|(pred, complete)| (pred, *complete)),
                    self.runtime_predicate.as_ref(),
                    &self.probe_filters,
                    self.residual_present,
                    context.float_policy(),
                )
            {
                drop(coverage);
                let stage1 =
                    super::early_filter::run_stage1(self, early_plan, group, session, context)?;
                self.key_filter_rows_decoded = self
                    .key_filter_rows_decoded
                    .checked_add(group.rows)
                    .ok_or_else(|| failed("key filter decoded rows overflow"))?;
                self.key_filter_rows_selected = self
                    .key_filter_rows_selected
                    .checked_add(stage1.positions.count())
                    .ok_or_else(|| failed("key filter selected rows overflow"))?;
                self.early_filter_groups_evaluated += 1;
                if self.early_filter_groups_evaluated >= 2
                    && self.key_filter_rows_decoded >= 32_768
                    && (u128::from(self.key_filter_rows_selected) * 100)
                        > (u128::from(self.key_filter_rows_decoded) * 85)
                {
                    self.early_filter_disabled = true;
                }
                if stage1.positions.count() == 0 {
                    self.decoded_groups += 1;
                    self.payload_columns_skipped_row_groups = self
                        .payload_columns_skipped_row_groups
                        .checked_add(1)
                        .ok_or_else(|| failed("payload skipped row groups overflow"))?;
                    self.next_group += 1;
                    continue;
                }
                self.active = Some(Decoder::open(self, group, Read::Payload(stage1), context)?);
                self.decoded_groups += 1;
                self.next_group += 1;
                continue;
            }
            if hit_fields > 0 {
                self.coverage_regions = self
                    .coverage_regions
                    .checked_add(1)
                    .ok_or_else(|| failed("coverage region counter overflow"))?;
            }
            if let Some(pending) = &mut coverage {
                pending.start_publication(&self.prepared, context);
            }
            self.coverage = coverage;
            if !all_covered {
                match Decoder::open(self, group, Read::Demand, context) {
                    Ok(decoder) => {
                        self.active = Some(decoder);
                        self.decoded_groups += 1;
                    }
                    Err(error) => {
                        if let Some(mut cov) = self.coverage.take()
                            && let Some(ticket) = cov.ticket.take()
                            && let Some((store, _)) = context.columnar_coverage()
                        {
                            store.discard(ticket);
                        }
                        return Err(error);
                    }
                }
            }
            self.next_group += 1;
        }
    }

    fn next_covered(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ResidentMemorySource, u64)>> {
        let Some(coverage) = &mut self.coverage else {
            return Ok(None);
        };
        if !coverage.acquired.missing.is_empty() || coverage.emitted_rows == coverage.expected_rows
        {
            return Ok(None);
        }
        let rows = usize::try_from(
            (coverage.expected_rows - coverage.emitted_rows).min(batch_work::MAX_ROWS as u64),
        )
        .map_err(failed)?;
        let first_row = coverage
            .region
            .first_row
            .checked_add(coverage.emitted_rows)
            .ok_or_else(|| failed("native coverage source position overflow"))?;
        let source = coverage
            .compose(&self.prepared, session, context, first_row, rows, None)?
            .ok_or_else(|| failed("complete coverage requires a retained field"))?;
        coverage.emitted_rows += rows as u64;
        let hit_fields = coverage.hit_fields();
        self.record_served(rows, hit_fields)?;
        Ok(Some((source, first_row)))
    }

    fn accept_decoded(
        &mut self,
        batch: arrow_array::RecordBatch,
        first_row: u64,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ResidentMemorySource> {
        let rows = batch.num_rows();
        let (source, detached) =
            ResidentMemorySource::from_local_arrow_with_coverage(session, batch, context)?;
        let hit_fields = self.coverage.as_ref().map_or(0, ReaderCoverage::hit_fields);
        let source = if let Some(coverage) = &mut self.coverage {
            coverage.emitted_rows = coverage
                .emitted_rows
                .checked_add(rows as u64)
                .filter(|rows| *rows <= coverage.expected_rows)
                .ok_or_else(|| failed("coverage exceeded its admitted extent"))?;

            // Reserve delivery wrappers before the store can own the batch.
            // With no hits we can always deliver the original intake if the
            // optional reservation or publication declines.
            let delivery = if hit_fields > 0 || (coverage.ticket.is_some() && detached.is_some()) {
                coverage.compose(
                    &self.prepared,
                    session,
                    context,
                    first_row,
                    rows,
                    Some(&source),
                )?
            } else {
                None
            };
            if let Some(ticket) = coverage.ticket
                && let Some((store, _)) = context.columnar_coverage()
                && (delivery.is_none()
                    || !detached.is_some_and(|batch| store.append(ticket, first_row, batch)))
            {
                store.discard(ticket);
                coverage.ticket = None;
            }
            if hit_fields > 0 || coverage.ticket.is_some() {
                delivery.ok_or_else(|| failed("coverage delivery requires credited fields"))?
            } else {
                source
            }
        } else {
            source
        };
        self.record_served(rows, hit_fields)?;
        Ok(source)
    }

    fn record_served(&mut self, rows: usize, hit_fields: usize) -> Result<()> {
        self.served_rows = self
            .served_rows
            .checked_add(rows as u64)
            .ok_or_else(|| failed("served source rows overflow"))?;
        self.coverage_field_rows = (rows as u64)
            .checked_mul(hit_fields as u64)
            .and_then(|count| self.coverage_field_rows.checked_add(count))
            .ok_or_else(|| failed("native coverage work counter overflow"))?;
        Ok(())
    }
}

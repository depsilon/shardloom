//! Transfer bounded column pages from complete discovery to the same held
//! source's ordinary text reader. No independent file owner or lookup key.

use super::{
    DataType, Frames, LiveMemoryPool, MemoryLease, Ordering, OwnedBatch, RecordBatch, Result,
    ScalarValue, Schema, SchemaRef, TextDiscovery, TextReadMetrics, TextRecordBatchBuilder,
    credited_batch, failed, positions::INITIAL_ROWS as ROWS,
};
use crate::{
    resident_session::ResidentVortexSession, universal_format_io::demanded::ColumnarCursor,
};
use arrow_array::builder::{ArrayBuilder, Int64Builder, ListBuilder, StringBuilder, make_builder};
use arrow_schema::TimeUnit;
use shardloom_exec::live_memory::OptionalMemoryReclaimer;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Read, Seek, SeekFrom, Take},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64},
    },
};

const MAX_FIELDS: usize = 8;
const MAX_BYTES: u64 = 128 << 20;
const MAX_NAME: usize = 256;
const METADATA: u64 = 32 << 10;
// A short text field can use up to this many bytes across a whole page.
// Reserve its payload and offsets before constructing a builder. A single
// long value is fine when the total fits. No growable, uncredited tail.
const TEXT_BYTES: usize = ROWS * 12;
// Bound child storage across the whole page, independently of row lengths.
// A page that cannot fit is read in full from its original record boundary.
const LIST_VALUES: usize = ROWS * 2;

struct Page {
    batch: Arc<OwnedBatch>,
    next: u64,
    // Only the discovery queue counts against the session's retention
    // allowance. The underlying buffers hold live credit through delivery.
    _retained: MemoryLease,
}

#[derive(Default)]
struct Pages {
    abandoned: AtomicBool,
    pages: Mutex<BTreeMap<usize, Page>>,
}

impl std::fmt::Debug for Pages {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscoveryPages").finish_non_exhaustive()
    }
}

impl OptionalMemoryReclaimer for Pages {
    fn reclaim_optional_memory(&self) {
        self.abandoned.store(true, Ordering::Release);
        if let Ok(mut pages) = self.pages.try_lock() {
            pages.clear();
        }
    }
}

pub(super) struct Hint {
    names: BTreeSet<String>,
    pages: Arc<Pages>,
    credit: MemoryLease,
    retained: MemoryLease,
}

impl TextDiscovery {
    /// Suggest bounded columns for a single reader of this held source.
    /// An explicit empty projection requests the first physical field as
    /// a row carrier for cardinality-only plans.
    /// Only fully checked pages matching the actual projection can be consumed.
    #[must_use]
    pub fn with_projection_hint(
        mut self,
        session: &ResidentVortexSession,
        names: &BTreeSet<String>,
    ) -> Self {
        let pool = &self.reader.memory;
        if self.reader.direct_offsets
            && matches!(self.reader.framing, super::TextFraming::Csv)
            && self.identity.generation.len >= 65_536
            && names.len() <= MAX_FIELDS
            && names.iter().all(|name| name.len() <= MAX_NAME)
            && pool.owns_same_pool(&session.shared_memory_pool())
            && available(pool) >= 1 << 20
            && let Ok(Some(credit)) = pool.try_reserve(METADATA)
        {
            let pages = Arc::new(Pages::default());
            let endpoint: Arc<dyn OptionalMemoryReclaimer> = pages.clone();
            let limit = (pool.snapshot().limit_bytes / 16).min(MAX_BYTES);
            if let Some(budget) =
                session.register_discovery(&self.identity, Arc::downgrade(&endpoint), limit)
                && let Ok(Some(retained)) = budget.try_reserve(METADATA)
            {
                self.hint = Some(Hint {
                    names: names.clone(),
                    pages,
                    credit,
                    retained,
                });
            }
        }
        self
    }
}

fn available(pool: &LiveMemoryPool) -> u64 {
    let live = pool.snapshot();
    live.limit_bytes
        .saturating_sub(live.reserved_bytes)
        .min(live.limit_bytes / 16)
        .min(MAX_BYTES)
}

pub(super) struct Capture {
    remaining: Arc<[usize]>,
    schema: SchemaRef,
    names: Vec<String>,
    coverage: Coverage,
    building: Option<PageBuilder>,
    page_bytes: u64,
}

// One producer owns the checked values of a single page. Only the
// discovery cursor owns the prefix, budget and right to publish.
pub(super) struct PageBuilder {
    remaining: Arc<[usize]>,
    next: usize,
    builder: TextRecordBatchBuilder,
    credit: MemoryLease,
    retained: MemoryLease,
}

impl Capture {
    pub(super) fn start(mut hint: Hint, declared: &Schema, header: &[String]) -> Option<Self> {
        if hint.names.is_empty() {
            let first = header.first().filter(|name| name.len() <= MAX_NAME)?;
            hint.names.insert(first.clone());
        }
        if declared.fields().len() != header.len() {
            return None;
        }
        let mut fields = Vec::with_capacity(hint.names.len());
        let mut page_bytes = 4096;
        let mut ordinals = Vec::with_capacity(hint.names.len());
        let mut names = Vec::with_capacity(hint.names.len());
        for (index, name) in header.iter().enumerate() {
            let field = declared.field_with_name(name).ok()?;
            if hint.names.contains(name) {
                let data_bytes = match field.data_type() {
                    DataType::Int64
                    | DataType::UInt64
                    | DataType::Float64
                    | DataType::Timestamp(TimeUnit::Microsecond, None) => ROWS * 8,
                    DataType::Date32 => ROWS * 4,
                    DataType::Boolean => ROWS / 8,
                    DataType::Decimal128(_, _) => ROWS * 16,
                    DataType::Utf8 => (ROWS + 1) * 4 + TEXT_BYTES,
                    DataType::List(field)
                        if field.is_nullable() && field.data_type() == &DataType::Int64 =>
                    {
                        (ROWS + 1) * 4 + LIST_VALUES * 8 + LIST_VALUES.div_ceil(8) + 2048
                    }
                    _ => return None,
                };
                // Include validity plus the builder, finished array and owner.
                page_bytes += (data_bytes + ROWS / 8 + 2048) as u64;
                fields.push(field.clone().with_nullable(true));
                ordinals.push(index);
                names.push(name.clone());
            }
        }
        let width = names.len();
        if width != hint.names.len() {
            return None;
        }
        let mut capture = Self {
            remaining: ordinals.iter().map(|index| header.len() - index).collect(),
            schema: Arc::new(Schema::new(fields)),
            names,
            coverage: Coverage {
                ordinals,
                pages: hint.pages,
                credit: hint.credit,
                retained: hint.retained,
            },
            building: None,
            page_bytes,
        };
        capture.building = Some(capture.new_page()?);
        Some(capture)
    }

    pub(super) fn new_page(&mut self) -> Option<PageBuilder> {
        let pool = self.coverage.credit.pool();
        let live = pool.snapshot();
        if live.limit_bytes.saturating_sub(live.reserved_bytes) < self.page_bytes * 4
            || self.coverage.pages.abandoned.load(Ordering::Acquire)
        {
            return None;
        }
        let retained = self
            .coverage
            .retained
            .pool()
            .try_reserve(self.page_bytes)
            .ok()??;
        let lease = pool.try_reserve(self.page_bytes).ok()??;
        let builder = TextRecordBatchBuilder::with_builders(
            Arc::clone(&self.schema),
            &self.names,
            ROWS,
            "text discovery",
            |dtype, rows| match dtype {
                DataType::Utf8 => Box::new(StringBuilder::with_capacity(rows, TEXT_BYTES)),
                DataType::List(field) => Box::new(
                    ListBuilder::with_capacity(Int64Builder::with_capacity(LIST_VALUES), rows)
                        .with_field(Arc::clone(field)),
                ),
                _ => make_builder(dtype, rows),
            },
        )
        .ok()?;

        Some(PageBuilder {
            remaining: Arc::clone(&self.remaining),
            next: 0,
            builder,
            credit: lease,
            retained,
        })
    }

    pub(super) fn current(&mut self) -> Option<&mut PageBuilder> {
        if self.building.is_none() {
            self.building = self.new_page();
        }
        self.building.as_mut()
    }

    pub(super) fn observe_values(&mut self, values: &[ScalarValue]) {
        // Adapters without a positional observer supply complete values
        // past the profile too. Acquire the next page just as an observer
        // would, after the previous page has been handed to the reader.
        if let Some(page) = self.current() {
            for slot in 0..page.remaining.len() {
                let remaining = page.remaining[slot];
                // Discovery has already checked the full row width.
                page.observe(remaining, &values[values.len() - remaining]);
            }
        }
    }

    pub(super) fn append(
        &mut self,
        rows: usize,
        reader: &mut Frames,
        metrics: &TextReadMetrics,
    ) -> Option<()> {
        self.building.as_mut()?.complete_row()?;
        if rows.is_multiple_of(ROWS) {
            let page = self.building.take()?;
            self.store(page, rows, reader.completed_offset(metrics).ok()?)?;
        }
        Some(())
    }

    pub(super) fn accept(&mut self, page: PageBuilder, rows: usize, next: u64) -> Option<()> {
        if rows.is_multiple_of(ROWS) {
            self.store(page, rows, next)
        } else {
            self.building = Some(page);
            Some(())
        }
    }

    fn store(&self, page: PageBuilder, rows: usize, next: u64) -> Option<()> {
        let PageBuilder {
            builder,
            credit,
            retained,
            ..
        } = page;
        let batch = builder.finish().ok()?;
        if batch.get_array_memory_size() as u64 > credit.bytes()
            || batch.num_rows() != (rows - 1) % ROWS + 1
        {
            return None;
        }
        let page = Page {
            batch: Arc::new(credited_batch(batch, credit).ok()?),
            _retained: retained,
            next,
        };
        let mut pages = self.coverage.pages.pages.lock().ok()?;
        if self.coverage.pages.abandoned.load(Ordering::Acquire) {
            return None;
        }
        pages.insert((rows - 1) / ROWS, page);
        Some(())
    }

    pub(super) fn finish(mut self, rows: usize, len: u64) -> Option<Coverage> {
        if !rows.is_multiple_of(ROWS)
            && let Some(page) = self.building.take()
        {
            // A rejected final allocation does not invalidate earlier pages.
            let _ = self.store(page, rows, len);
        }
        self.completed()
    }

    pub(super) fn completed(self) -> Option<Coverage> {
        if self.coverage.pages.abandoned.load(Ordering::Acquire)
            || self.coverage.pages.pages.lock().ok()?.is_empty()
        {
            return None;
        }
        Some(self.coverage)
    }
}

impl PageBuilder {
    #[inline]
    pub(super) fn requested(&self, remaining: usize) -> bool {
        self.remaining.get(self.next) == Some(&remaining)
    }

    fn target(&mut self, remaining: usize) -> Option<&mut TextRecordBatchBuilder> {
        self.requested(remaining).then_some(&mut self.builder)
    }

    pub(super) fn complete_row(&mut self) -> Option<()> {
        if self.next != self.remaining.len() {
            return None;
        }
        self.next = 0;
        Some(())
    }

    pub(super) fn observe_text(&mut self, remaining: usize, value: Option<&str>) {
        let slot = self.next;
        let Some(batch) = self.target(remaining) else {
            return;
        };
        let Some(strings) = batch.builders[slot]
            .as_any_mut()
            .downcast_mut::<StringBuilder>()
        else {
            return;
        };
        if value.is_some_and(|s| s.len() > TEXT_BYTES.saturating_sub(strings.values_slice().len()))
        {
            return;
        }
        strings.append_option(value);
        self.next += 1;
    }

    pub(super) fn observe(&mut self, remaining: usize, value: &ScalarValue) {
        if let ScalarValue::Utf8(text) = value {
            self.observe_text(remaining, Some(text));
            return;
        }
        let slot = self.next;
        let Some(batch) = self.target(remaining) else {
            return;
        };
        let field = batch.schema.field(slot);
        if matches!(field.data_type(), DataType::List(_)) {
            let Some(list) = batch.builders[slot]
                .as_any_mut()
                .downcast_mut::<ListBuilder<Int64Builder>>()
            else {
                return;
            };
            match value {
                ScalarValue::Null => list.append(false),
                ScalarValue::List(values)
                    if values.len() <= LIST_VALUES.saturating_sub(list.values_ref().len()) =>
                {
                    for value in values {
                        match value {
                            ScalarValue::Int64(n) => list.values().append_value(*n),
                            ScalarValue::Null => list.values().append_null(),
                            _ => return,
                        }
                    }
                    list.append(true);
                }
                _ => return,
            }
            self.next += 1;
            return;
        }
        if super::super::append_scalar_to_arrow_builder(
            batch.builders[slot].as_mut(),
            field.data_type(),
            value,
            field.name(),
            &batch.context,
        )
        .is_ok()
        {
            self.next += 1;
        }
    }
}

pub(super) struct Coverage {
    ordinals: Vec<usize>,
    pages: Arc<Pages>,
    credit: MemoryLease,
    retained: MemoryLease,
}

// The original admitted cursor is untouched until a page is missing. Seek
// once, shortening the byte limit by exactly the records already consumed.
struct Resume {
    input: Take<ColumnarCursor>,
    next: Option<Arc<AtomicU64>>,
}

impl Read for Resume {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if let Some(next) = self.next.take() {
            let next = next.load(Ordering::Relaxed);
            if next != 0 {
                let start = self.input.get_mut().stream_position()?;
                let remaining = next
                    .checked_sub(start)
                    .and_then(|used| self.input.limit().checked_sub(used))
                    .ok_or_else(|| std::io::Error::other("discovery page outside held range"))?;
                self.input.get_mut().seek(SeekFrom::Start(next))?;
                self.input.set_limit(remaining);
            }
        }
        self.input.read(buffer)
    }
}

pub(super) struct Replay {
    slots: Vec<usize>,
    current: Option<Page>,
    next: Arc<AtomicU64>,
    _credit: MemoryLease,
}

impl Coverage {
    pub(super) fn bind(&self, projection: &[usize], first: usize) -> Option<Replay> {
        if !first.is_multiple_of(ROWS)
            || projection.is_empty()
            || projection.len() > self.ordinals.len()
            || self.pages.abandoned.load(Ordering::Acquire)
            || !self.pages.pages.lock().ok()?.contains_key(&(first / ROWS))
        {
            return None;
        }
        let credit = self.credit.pool().try_reserve(2048).ok()??;
        let slots = projection
            .iter()
            .map(|field| self.ordinals.iter().position(|item| item == field))
            .collect::<Option<Vec<_>>>()?;
        Some(Replay {
            slots,
            current: None,
            next: Arc::default(),
            _credit: credit,
        })
    }
}

impl Replay {
    pub(super) fn deferred(&self, input: Take<ColumnarCursor>) -> Box<dyn Read + Send> {
        Box::new(Resume {
            input,
            next: Some(Arc::clone(&self.next)),
        })
    }

    pub(super) fn read(
        &mut self,
        coverage: &Coverage,
        schema: &SchemaRef,
        first: usize,
        limit: usize,
    ) -> Result<Option<OwnedBatch>> {
        let offset = first % ROWS;
        if self.current.is_none() && offset == 0 {
            let Ok(mut entries) = coverage.pages.pages.lock() else {
                return Ok(None);
            };
            if coverage.pages.abandoned.load(Ordering::Acquire) {
                entries.clear();
                return Ok(None);
            }
            self.current = entries.remove(&(first / ROWS));
        }
        let Some(page) = &self.current else {
            return Ok(None);
        };
        let count = limit.min(page.batch.num_rows() - offset);
        let credit = coverage
            .credit
            .pool()
            .reserve(2048 + self.slots.len() as u64 * 512)?;
        let columns = self
            .slots
            .iter()
            .map(|index| page.batch.column(*index).slice(offset, count))
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(schema), columns).map_err(failed)?;
        let result = OwnedBatch::with_owner(batch, Arc::new((Arc::clone(&page.batch), credit)));
        if offset + count == page.batch.num_rows() {
            self.next.store(page.next, Ordering::Relaxed);
            self.current = None;
        }
        Ok(Some(result))
    }
}

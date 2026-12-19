//! Transfer fixed-width pages from complete discovery to the same held
//! source's ordinary text reader. No independent file owner or lookup key.

use super::{
    DataType, Frames, LiveMemoryPool, MemoryLease, Ordering, OwnedBatch, RecordBatch, Result,
    ScalarValue, Schema, SchemaRef, TextDiscovery, TextReadMetrics, TextRecordBatchBuilder,
    credited_batch, failed, positions::INITIAL_ROWS as ROWS,
};
use crate::{
    resident_session::ResidentVortexSession, universal_format_io::demanded::ColumnarCursor,
};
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

struct Page {
    batch: Arc<OwnedBatch>,
    next: u64,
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
}

impl TextDiscovery {
    /// Suggest fixed-width columns for a single consumer of this held source.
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
            && (1..=MAX_FIELDS).contains(&names.len())
            && names.iter().all(|name| name.len() <= MAX_NAME)
            && pool.owns_same_pool(&session.shared_memory_pool())
            && available(pool) >= 1 << 20
            && let Ok(Some(credit)) = pool.try_reserve(METADATA)
        {
            let pages = Arc::new(Pages::default());
            let endpoint: Arc<dyn OptionalMemoryReclaimer> = pages.clone();
            if session.register_discovery(&self.identity, Arc::downgrade(&endpoint)) {
                self.hint = Some(Hint {
                    names: names.clone(),
                    pages,
                    credit,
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

pub(super) struct Cells {
    // Remaining input width at each selected source position, in file order.
    remaining: Vec<usize>,
    values: Vec<ScalarValue>,
}

impl Cells {
    pub(super) fn requested(&self, remaining: usize) -> bool {
        self.remaining.get(self.values.len()) == Some(&remaining)
    }

    pub(super) fn observe(&mut self, remaining: usize, value: &ScalarValue) {
        if self.requested(remaining)
            && matches!(
                value,
                ScalarValue::Null
                    | ScalarValue::Int64(_)
                    | ScalarValue::UInt64(_)
                    | ScalarValue::Float64(_)
                    | ScalarValue::Boolean(_)
            )
        {
            self.values.push(value.clone());
        }
    }
}

pub(super) struct Capture {
    pub(super) cells: Cells,
    schema: SchemaRef,
    names: Vec<String>,
    coverage: Coverage,
    building: Option<(TextRecordBatchBuilder, MemoryLease)>,
    page_bytes: u64,
    used: u64,
}

impl Capture {
    pub(super) fn start(hint: Hint, declared: &Schema, header: &[String]) -> Option<Self> {
        if declared.fields().len() != header.len() {
            return None;
        }
        let mut fields = Vec::with_capacity(hint.names.len());
        let mut ordinals = Vec::with_capacity(hint.names.len());
        let mut names = Vec::with_capacity(hint.names.len());
        for (index, name) in header.iter().enumerate() {
            let field = declared.field_with_name(name).ok()?;
            if hint.names.contains(name) {
                if !matches!(
                    field.data_type(),
                    DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Boolean
                ) {
                    return None;
                }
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
            cells: Cells {
                remaining: ordinals.iter().map(|index| header.len() - index).collect(),
                values: Vec::with_capacity(width),
            },
            schema: Arc::new(Schema::new(fields)),
            names,
            coverage: Coverage {
                ordinals,
                pages: hint.pages,
                credit: hint.credit,
            },
            building: None,
            // Full data + validity, padded array structures, page and tree entry.
            page_bytes: (ROWS as u64 * 8 + ROWS as u64 / 8 + 2048) * width as u64 + 4096,
            used: METADATA,
        };
        capture.begin_page()?;
        Some(capture)
    }

    fn begin_page(&mut self) -> Option<()> {
        let pool = self.coverage.credit.pool();
        let total = self.used.checked_add(self.page_bytes)?;
        let live = pool.snapshot();
        if total > (live.limit_bytes / 16).min(MAX_BYTES)
            || live.limit_bytes.saturating_sub(live.reserved_bytes) < self.page_bytes * 4
            || self.coverage.pages.abandoned.load(Ordering::Acquire)
        {
            return None;
        }
        let lease = pool.try_reserve(self.page_bytes).ok()??;
        let builder = TextRecordBatchBuilder::new(
            Arc::clone(&self.schema),
            &self.names,
            ROWS,
            "text discovery",
        )
        .ok()?;
        self.building = Some((builder, lease));
        self.used = total;
        Some(())
    }

    pub(super) fn sample(&mut self, values: &[ScalarValue]) {
        for &index in &self.coverage.ordinals {
            if let Some(value) = values.get(index) {
                self.cells.observe(values.len() - index, value);
            }
        }
    }

    pub(super) fn append(
        &mut self,
        rows: usize,
        reader: &mut Frames,
        metrics: &TextReadMetrics,
    ) -> Option<()> {
        if self.building.is_none() {
            self.begin_page()?;
        }
        self.building
            .as_mut()?
            .0
            .append_row(&self.cells.values)
            .ok()?;
        self.cells.values.clear();
        if rows.is_multiple_of(ROWS) {
            self.store(rows, reader.completed_offset(metrics).ok()?)?;
        }
        Some(())
    }

    fn store(&mut self, rows: usize, next: u64) -> Option<()> {
        let (builder, credit) = self.building.take()?;
        let batch = builder.finish().ok()?;
        if batch.get_array_memory_size() as u64 > credit.bytes()
            || batch.num_rows() != (rows - 1) % ROWS + 1
        {
            return None;
        }
        let page = Page {
            batch: Arc::new(credited_batch(batch, credit).ok()?),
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
        if rows == 0 || self.coverage.pages.abandoned.load(Ordering::Acquire) {
            return None;
        }
        if !rows.is_multiple_of(ROWS) {
            self.store(rows, len)?;
        }
        Some(self.coverage)
    }
}

pub(super) struct Coverage {
    ordinals: Vec<usize>,
    pages: Arc<Pages>,
    credit: MemoryLease,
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

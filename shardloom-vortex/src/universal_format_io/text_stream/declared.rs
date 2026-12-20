//! The held cursor supplies complete records. Only the existing positional
//! observer runs independently, under the session's ordered range controller.

use super::{
    Frames, Record, Result, TextDiscovery, TextFraming, TextPositionalObserver, TextReadMetrics,
    discovery::{DeclaredPage, Discovery},
    failed,
    positions::{Directory, INITIAL_ROWS as ROWS},
    projection::{Capture, Coverage, PageBuilder},
    record_charge,
};
use crate::{
    local_primitives::prepared_relational::ranges,
    resident_session::{NativeExecutionContext, ResidentVortexSession},
};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::MemoryLease};
use std::sync::Arc;

// One page per lane. An outlier stays on the original cursor with its
// existing grow-before-append admission. Never read it again from storage.
const PAGE_BYTES: usize = 8 << 20;
const RECORD_BYTES: usize = 16 << 10;
const MAX_WINDOW_BYTES: u64 = 128 << 20;

impl TextDiscovery {
    /// Allow independent validation of fully declared positional rows
    /// during input binding. Requires a stateless, order-independent
    /// observer. A busy or serving session keeps its existing cursor.
    #[must_use]
    pub fn with_declared_workers(mut self, session: &ResidentVortexSession) -> Self {
        if self.reader.direct_offsets
            && matches!(self.reader.framing, TextFraming::Csv)
            && self.identity.generation.len >= 1 << 20
            && session.parallelism() > 1
            && self.reader.memory.owns_same_pool(session.memory())
        {
            self.workers = Some(session.clone());
        }
        self
    }
}

pub(super) struct Window<'a, 'b> {
    pub(super) reader: &'a mut Frames,
    pub(super) record: &'a mut Record,
    pub(super) metrics: &'a TextReadMetrics,
    pub(super) index: &'a mut Directory,
    pub(super) observe: &'a TextPositionalObserver,
    pub(super) discovery: &'a mut Discovery<'b>,
    pub(super) capture: &'a mut Option<Capture>,
    pub(super) prefix: &'a mut Option<Coverage>,
    pub(super) rows: &'a mut usize,
    pub(super) largest: &'a mut usize,
    pub(super) width: usize,
    pub(super) expansion: u64,
}

struct Page {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    next: u64,
    fields: DeclaredPage,
    values: Option<PageBuilder>,
    _credit: MemoryLease,
}

impl Page {
    fn new(width: usize, credit: MemoryLease) -> Self {
        Self {
            bytes: Vec::with_capacity(PAGE_BYTES),
            ends: Vec::with_capacity(ROWS),
            next: 0,
            fields: DeclaredPage::new(width),
            values: None,
            _credit: credit,
        }
    }

    fn check(
        mut self,
        observe: &TextPositionalObserver,
        token: &CancellationToken,
    ) -> Result<Self> {
        let mut start = 0;
        for &end in &self.ends {
            token.check()?;
            let raw = std::str::from_utf8(&self.bytes[start..end]).map_err(failed)?;
            let mut row = self.fields.positions();
            row.capture = self.values.as_mut();
            observe(raw, &mut row, token)?;
            row.finish()?;
            if let Some(page) = &mut self.values
                && page.complete_row().is_none()
            {
                self.values = None;
            }
            start = end;
        }
        Ok(self)
    }
}

impl Window<'_, '_> {
    pub(super) fn run(&mut self, session: &ResidentVortexSession) -> Result<()> {
        // Workspace and the in-flight projection have separate leases.
        // Keep headroom for reconstruction of a split record and for the
        // next essential reservation if optional work must stop.
        let fixed = (PAGE_BYTES + ROWS * size_of::<usize>() + 8192) as u64;
        let scratch = record_charge(RECORD_BYTES, self.expansion)?;
        let workspace = fixed
            .saturating_add(DeclaredPage::bytes(self.width))
            .saturating_add(scratch);
        let live = self.reader.memory.snapshot();
        if live.limit_bytes.saturating_sub(live.reserved_bytes) / 8 < workspace
            || workspace > MAX_WINDOW_BYTES / 2
        {
            return Ok(());
        }
        let token = self.reader.cancellation.clone();
        session.try_with_input_workers(&token, |context| {
            self.read_pages(session, context, workspace)
        })
    }

    fn read_pages(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        workspace: u64,
    ) -> Result<()> {
        loop {
            context.check_cancelled()?;
            // Avoid speculative staging past the session's grant. The
            // controller also applies current available memory and any
            // active worker throttle. Only the actual window owns credit.
            let lanes = context
                .cpu_lanes()
                .min(usize::try_from(MAX_WINDOW_BYTES / workspace).unwrap_or(usize::MAX));
            let Some(grant) = ranges::admit(
                session,
                (lanes * ROWS) as u64,
                lanes,
                workspace * 4,
                1,
                context,
            )?
            else {
                return Ok(());
            };
            let Some(mut credit) = context
                .memory()
                .try_reserve(workspace * grant.workers as u64)?
            else {
                return Ok(());
            };
            let mut pages = Vec::with_capacity(grant.workers);
            let mut pending = Ok(());
            let mut complete = true;
            for _ in 0..grant.workers {
                let mut page = Page::new(self.width, credit.split(workspace)?);
                pending = self.fill(&mut page);
                complete = page.ends.len() == ROWS && pending.is_ok();
                if !page.ends.is_empty() {
                    page.values = self.capture.as_mut().and_then(Capture::new_page);
                    pages.push(page);
                }
                if !complete {
                    break;
                }
            }
            drop(credit);
            let observe = Arc::clone(self.observe);
            grant.run_units(
                session,
                context,
                pages,
                move |page, ctx| page.check(&observe, ctx.cancellation()),
                |page| self.merge(page),
            )?;
            // Errors from the framing cursor follow all earlier codec errors.
            pending?;
            if !complete {
                return Ok(());
            }
        }
    }

    fn fill(&mut self, page: &mut Page) -> Result<()> {
        while page.ends.len() < ROWS {
            self.reader.consume_buffered();
            if matches!(self.reader.state, super::State::Done) {
                break;
            }
            self.record.reset()?;
            let limit = RECORD_BYTES.min(PAGE_BYTES - page.bytes.len());
            if !self.reader.line_record(self.record, limit)? {
                break;
            }
            let bytes = self.reader.bytes(self.record);
            *self.largest = (*self.largest).max(bytes.len());
            page.bytes.extend_from_slice(bytes);
            page.ends.push(page.bytes.len());
        }
        if page.ends.len() == ROWS {
            page.next = self.reader.completed_offset(self.metrics)?;
        }
        Ok(())
    }

    fn merge(&mut self, page: Page) -> Result<()> {
        let n = page.ends.len();
        *self.rows = self
            .rows
            .checked_add(n)
            .ok_or_else(|| failed("text row count overflow"))?;
        page.fields.merge(self.discovery);
        if n == ROWS {
            self.index.observe_offset(*self.rows, page.next);
        }
        if let Some(capture) = self.capture
            && page
                .values
                .and_then(|values| capture.accept(values, *self.rows, page.next))
                .is_none()
        {
            *self.prefix = self.capture.take().and_then(Capture::completed);
        }
        Ok(())
    }
}

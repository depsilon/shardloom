//! Bounded source-batch writer subtrees with locally scoped EOF ordering.
//!
//! Unlike the upstream Chunked strategy's global-EOF children, each child owns
//! only descendants of one input sequence. Its EOF therefore precedes the next
//! source item. The wrapped strategy still drives all of its children together.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use futures::{StreamExt as _, future::BoxFuture, stream};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use vortex::{
    array::dtype::DType,
    error::{VortexResult, vortex_err},
    layout::{
        LayoutChildren, LayoutRef, LayoutStrategy, LayoutWriterContext, layout_children,
        layouts::chunked::ChunkedLayout,
        segments::SegmentSinkRef,
        sequence::{
            SendableSequentialStream, SequencePointer, SequentialStreamAdapter,
            SequentialStreamExt as _,
        },
    },
    session::VortexSession,
};

pub(crate) struct BoundedIngestLayout {
    child: Arc<dyn LayoutStrategy>,
    initial_chunks: usize,
    // Shared with the returned children: the provider drops the strategy before
    // serializing the footer, while the root and its references remain live.
    layout_references: Arc<Mutex<MemoryLease>>,
    started: AtomicBool,
    prefetch_input: bool,
    max_in_flight: usize,
    memory: Option<LiveMemoryPool>,
}

enum Slot<'a> {
    Pending(BoxFuture<'a, VortexResult<LayoutRef>>),
    Ready(VortexResult<LayoutRef>),
}

/// Poll every admitted writer at most once per wake. Release the completed
/// prefix in source order, even when a later writer was ready first. A
/// failed slot behind a pending writer closes admission until the earlier
/// writer completes and determines which error to return.
fn poll_children(
    slots: &mut VecDeque<Slot<'_>>,
    polled: usize,
    cx: &mut Context<'_>,
    children: &mut Vec<LayoutRef>,
) -> VortexResult<bool> {
    let mut can_admit = true;
    for slot in slots.iter_mut().skip(polled) {
        if let Slot::Pending(future) = slot
            && let Poll::Ready(result) = future.as_mut().poll(cx)
        {
            *slot = Slot::Ready(result);
        }
        if matches!(slot, Slot::Ready(Err(_))) {
            can_admit = false;
            break;
        }
    }
    while let Some(Slot::Ready(_)) = slots.front() {
        if let Some(Slot::Ready(child)) = slots.pop_front() {
            children.push(child?);
        }
    }
    Ok(can_admit)
}

struct ReservedLayoutChildren {
    // Drop the native collection before releasing its reservation.
    inner: Arc<dyn LayoutChildren>,
    references: Arc<Mutex<MemoryLease>>,
}

impl LayoutChildren for ReservedLayoutChildren {
    fn to_arc(&self) -> Arc<dyn LayoutChildren> {
        Arc::new(Self {
            // Native OwnedLayoutChildren::to_arc clones its Vec. Share the
            // existing collection instead, so clones need no second Vec lease.
            inner: Arc::clone(&self.inner),
            references: Arc::clone(&self.references),
        })
    }

    fn child(&self, idx: usize, dtype: &DType) -> VortexResult<LayoutRef> {
        self.inner.child(idx, dtype)
    }

    fn child_row_count(&self, idx: usize) -> u64 {
        self.inner.child_row_count(idx)
    }

    fn nchildren(&self) -> usize {
        self.inner.nchildren()
    }

    fn child_is_indivisible(&self, idx: usize) -> bool {
        self.inner.child_is_indivisible(idx)
    }
}

impl BoundedIngestLayout {
    pub(crate) fn new(
        child: Arc<dyn LayoutStrategy>,
        initial_chunks: usize,
        layout_references: MemoryLease,
    ) -> Self {
        Self {
            child,
            initial_chunks,
            layout_references: Arc::new(Mutex::new(layout_references)),
            started: AtomicBool::new(false),
            prefetch_input: false,
            max_in_flight: 1,
            memory: None,
        }
    }

    /// Retain one next input while writing a child; admitted by the stream owner.
    pub(crate) fn with_input_prefetch(mut self, enabled: bool) -> Self {
        self.prefetch_input = enabled;
        self
    }

    /// Allow up to `max_in_flight` chunk write streams governed dynamically by
    /// the shared [`LiveMemoryPool`] headroom controller.
    pub(crate) fn with_max_in_flight(
        mut self,
        max_in_flight: usize,
        memory: LiveMemoryPool,
    ) -> Self {
        self.max_in_flight = max_in_flight.max(1);
        self.memory = Some(memory);
        self
    }

    fn reserved_children(&self, children: Vec<LayoutRef>) -> Arc<dyn LayoutChildren> {
        Arc::new(ReservedLayoutChildren {
            inner: layout_children(children),
            references: Arc::clone(&self.layout_references),
        })
    }

    fn grow_references(&self, children: &mut Vec<LayoutRef>, capacity: usize) -> VortexResult<()> {
        let reference_bytes = |count: usize| {
            count
                .checked_mul(std::mem::size_of::<LayoutRef>())
                .and_then(|bytes| u64::try_from(bytes).ok())
                .ok_or_else(|| vortex_err!("bounded ingest layout-reference size overflow"))
        };
        let previous = children.capacity();
        if capacity <= previous {
            return Ok(());
        }
        let transient = previous
            .checked_add(capacity)
            .ok_or_else(|| vortex_err!("bounded ingest layout-reference capacity overflow"))?;
        let mut reservation = self
            .layout_references
            .lock()
            .map_err(|_| vortex_err!("bounded ingest layout-reference reservation poisoned"))?;
        // A reallocating Vec may retain its old allocation while obtaining the
        // replacement. Reserve both before requesting either allocation.
        reservation
            .resize(reference_bytes(transient)?)
            .map_err(|error| vortex_err!("bounded ingest layout-reference admission: {error}"))?;
        if let Err(error) = children.try_reserve_exact(capacity - children.len()) {
            reservation
                .resize(reference_bytes(previous)?)
                .map_err(|error| vortex_err!("bounded ingest reservation release: {error}"))?;
            return Err(vortex_err!(
                "bounded ingest layout-reference allocation failed: {error}"
            ));
        }
        reservation
            .resize(reference_bytes(children.capacity())?)
            .map_err(|error| vortex_err!("bounded ingest layout-reference admission: {error}"))?;
        Ok(())
    }

    async fn write_children(
        &self,
        ctx: &LayoutWriterContext,
        sink: &SegmentSinkRef,
        input: &mut SendableSequentialStream,
        session: &VortexSession,
        children: &mut Vec<LayoutRef>,
    ) -> VortexResult<u64> {
        let dtype = input.dtype().clone();
        let mut slots = VecDeque::new();
        let mut rows = 0_u64;
        let mut exhausted = false;
        let mut input_error = None;
        let mut lookahead = None;
        let serial = self.max_in_flight == 1;
        futures::future::poll_fn(|cx| {
            // Visit each admitted child once per wake, including any we start
            // below. A slow source must never strand a child behind its pull.
            let mut polled = 0;
            loop {
                if !poll_children(&mut slots, polled, cx, children)? {
                    return Poll::Pending;
                }
                polled = slots.len();
                if exhausted {
                    if !slots.is_empty() {
                        return Poll::Pending;
                    }
                    return Poll::Ready(input_error.take().map_or(Ok(rows), Err));
                }

                let limit = if serial {
                    1
                } else {
                    crate::ingest_cpu_lanes::governed_layout_in_flight(
                        self.max_in_flight,
                        self.memory.as_ref(),
                    )
                };
                let full = slots.len() >= limit;
                if full && !(serial && self.prefetch_input && lookahead.is_none()) {
                    return Poll::Pending;
                }
                let (sequence, array) = if let Some(item) = lookahead.take() {
                    item
                } else {
                    match input.poll_next_unpin(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(None) => {
                            exhausted = true;
                            continue;
                        }
                        Poll::Ready(Some(Err(error))) => {
                            input_error = Some(error);
                            exhausted = true;
                            continue;
                        }
                        Poll::Ready(Some(Ok(item))) if full => {
                            // The serial statistics owner can hold one input
                            // but never a second child, even for empty batches.
                            lookahead = Some(item);
                            return Poll::Pending;
                        }
                        Poll::Ready(Some(Ok(item))) => item,
                    }
                };
                if array.is_empty() {
                    continue;
                }
                let needed = children
                    .len()
                    .checked_add(slots.len())
                    .and_then(|count| count.checked_add(1))
                    .ok_or_else(|| {
                        vortex_err!("bounded ingest layout-reference capacity overflow")
                    })?;
                if needed > children.capacity() {
                    let capacity = children
                        .capacity()
                        .checked_mul(2)
                        .ok_or_else(|| {
                            vortex_err!("bounded ingest layout-reference capacity overflow")
                        })?
                        .max(needed);
                    self.grow_references(children, capacity)?;
                }
                rows = rows
                    .checked_add(
                        u64::try_from(array.len())
                            .map_err(|_| vortex_err!("bounded ingest row overflow"))?,
                    )
                    .ok_or_else(|| vortex_err!("bounded ingest row overflow"))?;
                // [item,0,...] < [item,1] < [next_item]. A child's EOF
                // never depends on polling another input or the global EOF.
                let (start, child_eof) = sequence.descend().split();
                let child = self.child.write_stream(
                    ctx.clone(),
                    Arc::clone(sink),
                    SequentialStreamAdapter::new(
                        dtype.clone(),
                        stream::iter([Ok((start.downgrade(), array))]),
                    )
                    .sendable(),
                    child_eof,
                    session,
                );
                slots.push_back(Slot::Pending(child));
            }
        })
        .await
    }
}

impl LayoutStrategy for BoundedIngestLayout {
    fn write_stream<'a, 'b, 'future>(
        &'a self,
        ctx: LayoutWriterContext,
        sink: SegmentSinkRef,
        mut input: SendableSequentialStream,
        eof: SequencePointer,
        session: &'b VortexSession,
    ) -> BoxFuture<'future, VortexResult<LayoutRef>>
    where
        'a: 'future,
        'b: 'future,
        Self: 'future,
    {
        Box::pin(async move {
            if self.started.swap(true, Ordering::AcqRel) {
                return Err(vortex_err!(
                    "bounded ingest layout strategy is owned by one writer"
                ));
            }
            let dtype = input.dtype().clone();
            let mut children = Vec::new();
            self.grow_references(&mut children, self.initial_chunks)?;
            let rows = self
                .write_children(&ctx, &sink, &mut input, session, &mut children)
                .await?;
            // Keep the enclosing EOF alive until all locally scoped children
            // finish. Child strategies may emit metadata at their own EOF.
            drop(eof);
            Ok(
                ChunkedLayout::try_new(rows, dtype, self.reserved_children(children), session)?
                    .into_layout(),
            )
        })
    }
}

#[cfg(test)]
#[path = "ingest_input_prefetch_tests.rs"]
mod input_prefetch_tests;

#[cfg(test)]
mod tests {
    use super::BoundedIngestLayout;
    use shardloom_exec::live_memory::LiveMemoryPool;
    use std::sync::Arc;
    use vortex::{
        array::dtype::{DType, Nullability},
        layout::{
            LayoutRef, layout_children,
            layouts::{chunked::ChunkedLayout, flat::writer::FlatLayoutStrategy},
        },
    };

    fn empty_child() -> LayoutRef {
        ChunkedLayout::new(
            0,
            DType::Bool(Nullability::NonNullable),
            layout_children(Vec::new()),
        )
        .into_layout()
    }

    #[test]
    fn reference_growth_charges_transient_storage_and_releases_after_error() {
        let unit = u64::try_from(std::mem::size_of::<LayoutRef>()).unwrap();
        let pool = LiveMemoryPool::new(2 * unit).unwrap();
        let strategy = BoundedIngestLayout::new(
            Arc::new(FlatLayoutStrategy::default()),
            0,
            pool.reserve(0).unwrap(),
        );
        let mut children = Vec::new();
        strategy.grow_references(&mut children, 1).unwrap();
        children.push(empty_child());
        assert_eq!(children.capacity(), 1);
        let error = strategy.grow_references(&mut children, 2).unwrap_err();
        assert!(error.to_string().contains("memory reservation denied"));
        assert_eq!(children.capacity(), 1, "denial must precede Vec growth");
        assert_eq!(pool.snapshot().reserved_bytes, unit);
        assert_eq!(pool.snapshot().denied_reservations, 1);
        drop(children);
        assert_eq!(
            pool.snapshot().reserved_bytes,
            unit,
            "writer retains footer credits"
        );
        drop(strategy);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn reference_growth_has_no_fixed_batch_ceiling_and_retains_footer_credits() {
        let unit = u64::try_from(std::mem::size_of::<LayoutRef>()).unwrap();
        let capacity = 65_537;
        let pool = LiveMemoryPool::new((u64::try_from(capacity).unwrap() + 1) * unit).unwrap();
        let strategy = BoundedIngestLayout::new(
            Arc::new(FlatLayoutStrategy::default()),
            0,
            pool.reserve(0).unwrap(),
        );
        let mut children = Vec::new();
        strategy.grow_references(&mut children, 1).unwrap();
        let child = empty_child();
        children.push(Arc::clone(&child));
        strategy.grow_references(&mut children, capacity).unwrap();
        children.resize(capacity, child);
        assert_eq!(children.capacity(), capacity);
        assert_eq!(
            pool.snapshot().peak_reserved_bytes,
            (u64::try_from(capacity).unwrap() + 1) * unit
        );
        assert_eq!(
            pool.snapshot().reserved_bytes,
            u64::try_from(capacity).unwrap() * unit
        );
        let root = ChunkedLayout::new(
            0,
            DType::Bool(Nullability::NonNullable),
            strategy.reserved_children(children),
        )
        .into_layout();
        assert_eq!(root.nslots(), capacity);
        let retained_root = Arc::clone(&root);
        drop(strategy);
        assert_eq!(
            pool.snapshot().reserved_bytes,
            u64::try_from(capacity).unwrap() * unit
        );
        drop(root);
        assert!(pool.snapshot().reserved_bytes > 0);
        drop(retained_root);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn cloned_layout_children_share_references_and_credits_after_strategy_drop() {
        let unit = u64::try_from(std::mem::size_of::<LayoutRef>()).unwrap();
        let pool = LiveMemoryPool::new(unit).unwrap();
        let strategy = BoundedIngestLayout::new(
            Arc::new(FlatLayoutStrategy::default()),
            0,
            pool.reserve(0).unwrap(),
        );
        let mut children = Vec::new();
        strategy.grow_references(&mut children, 1).unwrap();
        let child = empty_child();
        children.push(Arc::clone(&child));
        let children = strategy.reserved_children(children);
        let cloned = children.as_ref().to_arc();
        assert_eq!(Arc::strong_count(&child), 2, "to_arc must not copy the Vec");
        drop(strategy);
        assert_eq!(pool.snapshot().reserved_bytes, unit);
        drop(children);
        assert_eq!(pool.snapshot().reserved_bytes, unit);
        assert_eq!(cloned.nchildren(), 1);
        assert_eq!(cloned.child_row_count(0), 0);
        assert!(Arc::ptr_eq(
            &child,
            &cloned.child(0, child.dtype()).unwrap()
        ));
        drop(cloned);
        assert_eq!(Arc::strong_count(&child), 1);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

//! Numeric-only, post-coalescing compression for the isolated ingest candidate.
//!
//! The upstream dictionary probe decides a layout; it does not preserve a
//! non-dictionary compressed result. This adapter uses upstream compression on
//! the actual emitted chunks, after the last canonicalizing repartition.

use std::{sync::Arc, time::Instant};

use futures::future::BoxFuture;
use vortex::utils::aliases::hash_set::HashSet;
use vortex::{
    array::{
        ArrayId, ArrayRef, ExecutionCtx, VTable as _,
        arrays::{Chunked, Dict, Primitive, chunked::ChunkedArrayExt as _},
        dtype::DType,
        session::ArraySessionExt as _,
    },
    compressor::{BtrBlocksCompressor, BtrBlocksCompressorBuilder, CompressionSessionExt as _},
    editions::{ComponentKind, EditionSessionExt as _},
    error::VortexResult,
    layout::{
        LayoutRef, LayoutStrategy, LayoutWriterContext,
        layouts::compressed::{CompressingStrategy, CompressorPlugin},
        segments::SegmentSinkRef,
        sequence::{SendableSequentialStream, SequencePointer},
    },
    session::VortexSession,
};

use super::{IngestStageTimings, Stage};
use vortex_compressor::scheme::SchemeExt as _;

/// Keeps text, validity, dictionary codes/values, and statistics on their
/// existing routes. Only the non-Dict primitive data fallback enters this node.
#[derive(Clone)]
pub(super) struct NumericDataStrategy {
    numeric: Arc<dyn LayoutStrategy>,
    other: Arc<dyn LayoutStrategy>,
}

impl NumericDataStrategy {
    pub(super) fn with_concurrency(
        child: impl LayoutStrategy,
        concurrency: usize,
        timings: IngestStageTimings,
        session: &VortexSession,
    ) -> Self {
        let other: Arc<dyn LayoutStrategy> = Arc::new(child);
        let numeric = Arc::new(
            CompressingStrategy::new(Arc::clone(&other), NumericCompressor::new(timings, session))
                .with_concurrency(concurrency.max(1))
                // BtrBlocks computes its required statistics inside the measured
                // call. Avoid an additional unmeasured Stat::all() pass here;
                // existing Zoned and file-level statistics remain unchanged.
                .with_stats(&[]),
        );
        Self { numeric, other }
    }
}

impl LayoutStrategy for NumericDataStrategy {
    fn write_stream<'a, 'b, 'future>(
        &'a self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &'b VortexSession,
    ) -> BoxFuture<'future, VortexResult<LayoutRef>>
    where
        'a: 'future,
        'b: 'future,
        Self: 'future,
    {
        let child = if matches!(stream.dtype(), DType::Primitive(..)) {
            &self.numeric
        } else {
            &self.other
        };
        child.write_stream(ctx, segment_sink, stream, eof, session)
    }
}

struct NumericCompressor {
    compressor: BtrBlocksCompressor,
    allowed: HashSet<ArrayId>,
    timings: IngestStageTimings,
}

impl NumericCompressor {
    fn new(timings: IngestStageTimings, session: &VortexSession) -> Self {
        let allowed = session
            .enabled_component_ids(ComponentKind::Array)
            .into_iter()
            .collect::<Vec<_>>();
        // The umbrella provider exposes encoding admission, not scheme-ID
        // constructors. Removing Dict from the compressor output whitelist
        // removes both integer and floating dictionary schemes without adding
        // a direct provider dependency. Keep the full edition set for existing
        // serialized arrays that are already encoded and can be preserved.
        let compression_allowed = allowed
            .iter()
            .filter(|id| **id != Dict.id())
            .copied()
            .collect();
        Self {
            compressor: restricted_compressor(session, &compression_allowed),
            allowed: allowed.into_iter().collect(),
            timings,
        }
    }

    fn can_preserve(&self, chunk: &ArrayRef, session: &VortexSession) -> VortexResult<bool> {
        if chunk.is::<Primitive>() {
            return Ok(false);
        }
        let mut pending = vec![chunk.clone()];
        while let Some(array) = pending.pop() {
            // A physical encoding can have several wire forms. Ask its
            // serializer for this array's actual form and children; admitting
            // any registered variant would silently admit newer file layouts.
            let Some(serialized) = session.array_serialize(&array)? else {
                return Ok(false);
            };
            if !self.allowed.contains(&serialized.serialized_id) {
                return Ok(false);
            }
            pending.extend(serialized.children);
        }
        Ok(true)
    }
}

impl CompressorPlugin for NumericCompressor {
    fn compress_chunk(&self, chunk: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let start = Instant::now();
        let preserve = self.can_preserve(chunk, ctx.session())?;
        let result = if preserve {
            Ok(chunk.clone())
        } else {
            self.compressor.compress(chunk, ctx)
        };
        self.timings.record(
            if preserve {
                Stage::NumericPreserve
            } else {
                Stage::NumericCompress
            },
            start.elapsed(),
            chunk.len() as u64,
            chunk.nbytes(),
            result.as_ref().map_or(0, ArrayRef::nbytes),
        );
        result
    }
}

/// Retain the previous caller-specific output restriction in addition to the
/// provider's registered-scheme and writer-edition checks.
pub(super) fn restricted_compressor(
    session: &VortexSession,
    allowed_encodings: &HashSet<ArrayId>,
) -> BtrBlocksCompressor {
    let excluded = session
        .compression()
        .schemes()
        .iter()
        .filter(|scheme| {
            scheme
                .produced_encodings()
                .iter()
                .any(|id| !allowed_encodings.contains(id))
        })
        .map(|scheme| scheme.id())
        .collect::<Vec<_>>();
    BtrBlocksCompressorBuilder::from_session(session)
        .exclude_schemes(excluded)
        .build()
}

/// `DictStrategy` uses only the root encoding of a discarded probe. In the
/// pinned provider, `IntDictScheme` cannot win above half distinct non-nulls.
/// Count occupied bits as a lower bound: collisions can only defer to the
/// original compressor. Never infer eligibility from approximate statistics.
fn more_than_half_distinct<T: std::hash::Hash>(values: &[T]) -> bool {
    use std::hash::BuildHasher as _;

    // One KiB of stack, independent of the row count and key width. Restrict
    // this to the ordinary bounded writer's samples.
    const BITS: usize = 8192;
    if !(64..=BITS).contains(&values.len()) {
        return false;
    }
    let mut occupied = [0_u64; BITS / 64];
    let mut count = 0;
    let threshold = values.len() / 2;
    for value in values {
        let [a, b, ..] = rustc_hash::FxBuildHasher.hash_one(value).to_le_bytes();
        let index = usize::from(u16::from_le_bytes([a, b])) & (BITS - 1);
        let word = &mut occupied[index / 64];
        let bit = 1_u64 << (index % 64);
        count += usize::from(*word & bit == 0);
        *word |= bit;
        if count > threshold {
            return true;
        }
    }
    false
}

fn excludes_integer_dictionary(chunk: &ArrayRef) -> VortexResult<bool> {
    use vortex::array::{match_each_integer_ptype, validity::Validity};

    use vortex::array::arrays::{Slice, slice::SliceArraySlotsExt as _};

    // A lazy slice carries the same integer proof only over its actual
    // range. Inspect the child without executing any encoded expression.
    let (leaf, range) = chunk.as_opt::<Slice>().map_or_else(
        || (chunk, 0..chunk.len()),
        |slice| (slice.child(), slice.slice_range().clone()),
    );
    let Some(array) = leaf.as_opt::<Primitive>() else {
        return Ok(false);
    };
    let ptype = array.data().ptype();
    if !ptype.is_int()
        || !chunk.is_host()
        || !matches!(
            chunk.validity()?,
            Validity::AllValid | Validity::NonNullable
        )
    {
        return Ok(false);
    }
    Ok(match_each_integer_ptype!(ptype, |P| {
        more_than_half_distinct(&array.as_slice::<P>()[range])
    }))
}

#[path = "vortex_ingest_layout_probe.rs"]
mod layout_probe;

pub(crate) fn default_layout_probe(session: &VortexSession) -> impl CompressorPlugin {
    use vortex_compressor::builtins::{
        BinaryDictScheme, DecimalDictScheme, FloatDictScheme, IntDictScheme, StringDictScheme,
    };

    let known = [
        IntDictScheme.id(),
        FloatDictScheme.id(),
        DecimalDictScheme.id(),
        StringDictScheme.id(),
        BinaryDictScheme.id(),
    ];
    let known_dictionary_rules = session.compression().schemes().iter().all(|scheme| {
        known.contains(&scheme.id()) || !scheme.produced_encodings().contains(&Dict.id())
    });
    let provider = layout_probe::compressor(session);
    move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| {
        if known_dictionary_rules && excludes_integer_dictionary(chunk)? {
            Ok(chunk.clone())
        } else {
            provider.compress(chunk, ctx)
        }
    }
}

pub(super) fn measured_probe(
    session: &VortexSession,
    allowed_encodings: &HashSet<ArrayId>,
    timings: IngestStageTimings,
) -> Arc<dyn CompressorPlugin> {
    let dictionary_admitted = allowed_encodings.contains(&Dict.id());
    let compressor = restricted_compressor(session, allowed_encodings);
    Arc::new(move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| {
        // DictStrategy uses only the root Dict decision and discards every
        // other compressed result. With Dict excluded, probing a canonical
        // primitive cannot change that decision, but still canonicalizes,
        // compacts and gathers constant-detection statistics upstream. Leave
        // encoded inputs on the provider route: they may have a Dict root or
        // require execution before the decision can be made safely.
        let primitive_sample = chunk.is::<Primitive>()
            || chunk
                .as_opt::<Chunked>()
                .is_some_and(|parts| parts.iter_chunks().all(ArrayRef::is::<Primitive>));
        // Vortex 0.93 combines several source chunks for its probe. A sample
        // made entirely of primitive chunks has the same non-Dict decision.
        if !dictionary_admitted && primitive_sample {
            return Ok(chunk.clone());
        }
        let start = Instant::now();
        let result = compressor.compress(chunk, ctx);
        if matches!(chunk.dtype(), DType::Primitive(..)) {
            timings.record(
                Stage::NumericProbe,
                start.elapsed(),
                chunk.len() as u64,
                chunk.nbytes(),
                result.as_ref().map_or(0, ArrayRef::nbytes),
            );
        }
        result
    })
}

#[cfg(test)]
#[path = "vortex_ingest_numeric_encoding_tests.rs"]
mod tests;

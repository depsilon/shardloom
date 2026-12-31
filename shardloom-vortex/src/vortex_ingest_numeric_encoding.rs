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

/// Only the root encoding of the provider probe is used. The pinned
/// integer and decimal dictionary schemes both skip a population whose
/// distinct lower bound exceeds half its non-NULL values.
fn excludes_numeric_dictionary(chunk: &ArrayRef) -> VortexResult<bool> {
    use crate::writer_physical::{Objective, Scope, numeric_objective};
    Ok(numeric_objective(chunk, Scope::CompleteProbe)? == Objective::AvoidDictionary)
}

#[path = "vortex_ingest_layout_probe.rs"]
mod layout_probe;

pub(super) fn has_numeric_fields(dtype: &DType) -> bool {
    dtype.as_struct_fields_opt().is_some_and(|fields| {
        fields
            .fields()
            .any(|field| field.is_int() || field.is_decimal())
    })
}

fn known_dictionary_rules(session: &VortexSession) -> bool {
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
    session.compression().schemes().iter().all(|scheme| {
        known.contains(&scheme.id()) || !scheme.produced_encodings().contains(&Dict.id())
    })
}

/// A layout probe only needs the root dictionary decision. A real data
/// writer must still let the other admitted compression schemes compete.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) struct NumericCompression {
    ordinary: BtrBlocksCompressor,
    without_dictionary: Option<BtrBlocksCompressor>,
    #[cfg(test)]
    omission: Option<Arc<crate::writer_physical::observation::Witness>>,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl NumericCompression {
    pub(crate) fn new(session: &VortexSession) -> Self {
        use vortex_compressor::builtins::{DecimalDictScheme, IntDictScheme};
        Self {
            ordinary: BtrBlocksCompressor::from_session(session),
            #[cfg(test)]
            omission: crate::writer_physical::observation::capture(),
            without_dictionary: known_dictionary_rules(session).then(|| {
                BtrBlocksCompressorBuilder::from_session(session)
                    .exclude_schemes([IntDictScheme.id(), DecimalDictScheme.id()])
                    .build()
            }),
        }
    }

    pub(crate) fn compress(
        &self,
        chunk: &ArrayRef,
        ctx: &mut ExecutionCtx,
        complete: Option<(usize, crate::writer_physical::Objective)>,
    ) -> VortexResult<ArrayRef> {
        if let Some(compressor) = &self.without_dictionary
            && match complete {
                Some((rows, objective)) if rows == chunk.len() => {
                    #[cfg(test)]
                    if let Some(witness) = &self.omission {
                        witness
                            .reused
                            .store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    objective == crate::writer_physical::Objective::AvoidDictionary
                }
                _ => excludes_numeric_dictionary(chunk)?,
            }
        {
            #[cfg(test)]
            if let Some(witness) = &self.omission {
                witness
                    .omitted
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
            return compressor.compress(chunk, ctx);
        }
        self.ordinary.compress(chunk, ctx)
    }
}

pub(crate) fn default_layout_probe(session: &VortexSession) -> impl CompressorPlugin {
    let known_dictionary_rules = known_dictionary_rules(session);
    let provider = layout_probe::compressor(session);
    #[cfg(test)]
    let omission = crate::writer_physical::observation::capture();
    move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| {
        if known_dictionary_rules && excludes_numeric_dictionary(chunk)? {
            #[cfg(test)]
            if let Some(witness) = &omission {
                witness
                    .omitted
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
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

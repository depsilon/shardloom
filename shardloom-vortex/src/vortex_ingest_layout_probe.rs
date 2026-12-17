// SPDX-License-Identifier: Apache-2.0
//! Avoid producing text payloads that Vortex discards during dictionary selection.
//!
//! Only the default writer's `DictStrategy` receives this compressor. It inspects
//! the result's root type and consumes no compressed buffers. The data, stats
//! and dictionary-value writers retain the session's original compressor.

use std::sync::LazyLock;

use vortex::{
    array::{ArrayId, ArrayRef, Canonical, ExecutionCtx},
    compressor::{
        BtrBlocksCompressor, BtrBlocksCompressorBuilder, CompressionSession,
        CompressionSessionExt as _, Scheme,
    },
    error::VortexResult,
    session::VortexSession,
};
use vortex_compressor::{
    CascadingCompressor,
    scheme::{
        AncestorExclusion, CompressionEstimate, CompressorContext, DescendantExclusion,
        SchemeExt as _,
    },
    stats::{ArrayAndStats, GenerateStatsOptions},
};

/// In 0.93 these two schemes can never produce a dictionary at the root.
/// Sampling and child compression must remain real. They decide whether a
/// dictionary wins, including the compressed size of its own values.
#[derive(Debug)]
struct ProbeText(&'static dyn Scheme);

impl Scheme for ProbeText {
    fn scheme_name(&self) -> &'static str {
        self.0.scheme_name()
    }

    fn matches(&self, canonical: &Canonical) -> bool {
        self.0.matches(canonical)
    }

    fn produced_encodings(&self) -> Vec<ArrayId> {
        self.0.produced_encodings()
    }

    fn refine(&self, allowed: &dyn Fn(&ArrayId) -> bool) -> &dyn Scheme {
        let refined = self.0.refine(allowed);
        if std::ptr::addr_eq(refined, self.0) {
            self
        } else {
            refined
        }
    }

    fn stats_options(&self) -> GenerateStatsOptions {
        self.0.stats_options()
    }

    fn num_children(&self) -> usize {
        self.0.num_children()
    }

    fn descendant_exclusions(&self) -> Vec<DescendantExclusion> {
        self.0.descendant_exclusions()
    }

    fn ancestor_exclusions(&self) -> Vec<AncestorExclusion> {
        self.0.ancestor_exclusions()
    }

    fn expected_compression_ratio(
        &self,
        data: &ArrayAndStats,
        context: CompressorContext,
        exec: &mut ExecutionCtx,
    ) -> CompressionEstimate {
        self.0.expected_compression_ratio(data, context, exec)
    }

    fn compress(
        &self,
        compressor: &CascadingCompressor,
        data: &ArrayAndStats,
        context: CompressorContext,
        exec: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if !context.is_sample() && context.cascade_history().is_empty() {
            // Both outcomes of the provider's actual-size check (original
            // canonical array or this codec) imply the same non-Dict layout.
            return Ok(data.array().clone());
        }
        self.0.compress(compressor, data, context, exec)
    }
}

pub(super) fn compressor(session: &VortexSession) -> BtrBlocksCompressor {
    // The Vortex builder requires static scheme references. These contain only
    // immutable provider descriptors, never session data or input buffers.
    static TEXT: LazyLock<Vec<ProbeText>> = LazyLock::new(|| {
        CompressionSession::default()
            .schemes()
            .iter()
            .copied()
            .filter(|s| {
                matches!(
                    s.scheme_name(),
                    "vortex.string.fsst" | "vortex.string.onpair"
                )
            })
            .map(ProbeText)
            .collect()
    });

    let builder = BtrBlocksCompressorBuilder::from_session(session);
    let registered = session.compression();
    let schemes = registered.schemes();
    // SchemeId is the provider's uniqueness contract. Trait-object vtable
    // addresses can differ across codegen units for the same descriptor.
    if TEXT.len() != 2
        || !TEXT
            .iter()
            .all(|text| schemes.iter().any(|s| s.id() == text.id()))
    {
        return builder.build();
    }

    // Replacing in place preserves the upstream tie order. Start from the
    // caller's builder so edition and registered-encoding filters still apply.
    let mut probe = builder.exclude_schemes(schemes.iter().map(|s| s.id()));
    for &scheme in schemes {
        let replacement = TEXT.iter().find(|text| text.id() == scheme.id());
        probe = probe.with_new_scheme(match replacement {
            Some(text) => text,
            None => scheme,
        });
    }
    probe.build()
}

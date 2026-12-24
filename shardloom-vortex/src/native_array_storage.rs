//! Physical Vortex encodings admitted for native retention. Classification
//! inspects the array descriptor only. Each consumer separately checks its
//! operation, children, ownership and memory budget.

use vortex::array::ArrayRef;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VortexEncodedChunkDescriptor {
    Constant,
    Sparse,
    Slice,
    Shared,
    AlpRd,
    Zstd,
    Parts,
    Serialized,
}

impl VortexEncodedChunkDescriptor {
    /// One descriptor per requested physical array. Callers choose the
    /// fields they need without building a second schema or unpacking data.
    pub(crate) fn inspect(array: &ArrayRef) -> Option<Self> {
        Some(match array.encoding_id().as_ref() {
            "vortex.constant" => Self::Constant,
            "vortex.sparse" => Self::Sparse,
            "vortex.slice" => Self::Slice,
            "vortex.shared" => Self::Shared,
            "vortex.alprd" => Self::AlpRd,
            "vortex.zstd" => Self::Zstd,
            "shardloom.stored_decimal"
            | "vortex.alp"
            | "fastlanes.bitpacked.v2"
            | "fastlanes.for.v2" => Self::Parts,
            "vortex.null"
            | "vortex.bool"
            | "vortex.primitive"
            | "vortex.decimal"
            | "vortex.varbin"
            | "vortex.varbinview"
            | "vortex.list"
            | "vortex.listview"
            | "vortex.fixed_size_list"
            | "vortex.struct"
            | "vortex.ext"
            | "vortex.dict"
            | "vortex.chunked"
            | "vortex.runend"
            | "vortex.sequence"
            | "vortex.zigzag"
            | "vortex.fsst"
            | "vortex.bytebool"
            | "fastlanes.rle"
            | "fastlanes.delta"
            | "vortex.masked" => Self::Serialized,
            _ => return None,
        })
    }
}

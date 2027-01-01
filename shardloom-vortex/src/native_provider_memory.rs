//! Admission for selected pinned native canonicalization byte buffers.
//!
//! The session kernel wraps the existing decoder, retaining its native buffers
//! without copying bytes. This covers direct FSST execution and the finite
//! integer metadata providers below, plus concatenation of FSST, Zstd and
//! canonical string views, and primitive/Bool/decimal Chunked output builders.
//! Fixed-width Chunked append also admits the reviewed physical decoder scratch.
//! Other decoder trees/builders, structural metadata, allocator bookkeeping and
//! process RSS remain separate resource boundaries.

use std::{any::Any, sync::Arc};

use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use vortex::{
    array::{
        Array, ArrayParts, ArrayRef, ArraySlots, ArrayVTable, ArrayView, ExecutionCtx,
        ExecutionStep, IntoArray,
        arrays::{
            Bool, Chunked, Constant, Dict, Filter, Masked, Primitive, PrimitiveArray, ScalarFn,
            Slice, VarBinView, VarBinViewArray,
            dict::DictArraySlotsExt as _,
            filter::FilterArraySlotsExt as _,
            masked::{MaskedArrayExt as _, MaskedArraySlotsExt as _},
            scalar_fn::ScalarFnArrayExt as _,
        },
        buffer::BufferHandle,
        dtype::DType,
        match_each_integer_ptype,
        optimizer::kernels::{ArrayKernelsExt as _, ExecuteParentFn},
        scalar_fn::{
            ScalarFnVTable as _,
            builtin::{cast::Cast, fill_null::FillNull},
        },
        session::ArraySessionExt as _,
        validity::Validity,
    },
    buffer::{Alignment, BufferMut},
    encodings::{
        fastlanes::{
            BitPacked, Delta, DeltaArraySlotsExt as _, FoR, RLE, RLEArrayExt as _,
            RLEArraySlotsExt as _,
        },
        fsst::{FSST, FSSTArray, FSSTArraySlotsExt as _, FSSTSlots},
        runend::RunEnd,
        sequence::Sequence,
        sparse::{Sparse, SparseArraySlotsExt as _, SparseExt as _},
        zigzag::ZigZag,
    },
    error::{VortexResult, vortex_bail, vortex_ensure, vortex_err},
    session::{SessionExt as _, SessionVar, VortexSession},
};

#[path = "native_provider_chunked.rs"]
mod chunked;
#[cfg(unix)]
pub(crate) use chunked::concatenate_views;

#[cfg(unix)]
#[path = "native_provider_selected_text.rs"]
pub(crate) mod selected_text;

#[path = "native_provider_decimal.rs"]
pub(crate) mod decimal;

#[path = "native_provider_zstd_filter.rs"]
mod zstd_filter;

#[cfg(test)]
#[path = "native_provider_zstd_tests.rs"]
mod zstd_tests;

#[cfg(test)]
#[path = "native_provider_varbin_metadata_tests.rs"]
mod varbin_metadata_tests;

#[cfg(test)]
#[path = "native_provider_varbin_construction_tests.rs"]
mod varbin_construction_tests;

#[cfg(test)]
#[path = "native_provider_varbin_deserialize_tests.rs"]
mod varbin_deserialize_tests;

#[cfg(test)]
#[path = "native_provider_decode_tests.rs"]
mod decode_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_provider_file_metadata_tests.rs"]
mod file_metadata_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_provider_structural_metadata_tests.rs"]
mod structural_metadata_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_provider_file_statistics_tests.rs"]
mod file_statistics_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_provider_metadata_locators_tests.rs"]
mod metadata_locators_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_provider_chunked_offsets_tests.rs"]
mod chunked_offsets_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_provider_segment_map_tests.rs"]
mod segment_map_tests;

/// Establish retained metadata before tests measure per-execution cleanup.
/// This visits layout slots and split metadata without requesting segment data.
#[cfg(all(test, feature = "vortex-write"))]
pub(crate) fn materialize_file_metadata_for_test(file: &vortex::file::VortexFile) {
    fn visit(layout: &vortex::layout::LayoutRef) {
        for slot in 0..layout.nslots() {
            if let Some(child) = layout.slot(slot).unwrap() {
                visit(&child);
            }
        }
    }
    visit(file.footer().layout());
    let reader = file.layout_reader().unwrap();
    vortex::layout::scan::split_by::SplitBy::Layout
        .splits(
            reader.as_ref(),
            &(0..file.row_count()),
            &[vortex::array::dtype::FieldMask::All],
        )
        .unwrap();
}

#[derive(Clone, Debug)]
pub(crate) struct ProviderMemory {
    memory: LiveMemoryPool,
}

impl SessionVar for ProviderMemory {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Reuse the native session's existing pool for bounded operator metadata.
#[cfg(unix)]
pub(crate) fn shared_pool(session: &VortexSession) -> Option<LiveMemoryPool> {
    session
        .get_opt::<ProviderMemory>()
        .map(|owner| owner.memory.clone())
}

/// A proof over a field retains its bound root, including the file's
/// allocator-backed schema. The lazy schema also references this session.
/// Use the provider's recursive cache policy to keep such proofs local to
/// their readers. The built-in rules still compute both kinds of proof.
#[derive(Debug)]
struct ReaderScopedField;

impl vortex::expr::stats::rewrite::StatsRewriteRule for ReaderScopedField {
    fn scalar_fn_id(&self) -> vortex::array::scalar_fn::ScalarFnId {
        vortex::array::scalar_fn::builtin::get_item::GetItem.id()
    }

    fn is_cacheable(&self) -> bool {
        false
    }
}

/// Install before constructing execution contexts, which snapshot the registry.
/// An independent spill session inherits the registered kernels and this marker,
/// then replaces only its memory owner.
pub(crate) fn install(session: &VortexSession, memory: LiveMemoryPool) {
    if session.get_opt::<ProviderMemory>().is_none() {
        use vortex::expr::stats::StatsSessionExt as _;
        session.stats().register_rewrite(ReaderScopedField);
        decimal::register(session);
        session.kernels().register_execute_parent(
            Dict.id(),
            Chunked.id(),
            &[chunked::execute_shared_dictionary as ExecuteParentFn],
        );
        session.kernels().register_execute_parent(
            Filter.id(),
            vortex::encodings::zstd::Zstd.id(),
            &[zstd_filter::execute as ExecuteParentFn],
        );
        session.arrays().registry().read(|arrays| {
            for id in arrays.keys() {
                session.kernels().register_execute_parent(
                    FSST.id(),
                    *id,
                    &[execute_fsst as ExecuteParentFn],
                );
                session.kernels().register_execute_parent(
                    Chunked.id(),
                    *id,
                    &[chunked::execute as ExecuteParentFn],
                );
            }
        });
    }
    session.register(ProviderMemory { memory });
}

fn execute_fsst(
    _child: &ArrayRef,
    parent: &ArrayRef,
    _child_idx: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let Some(array) = parent.as_opt::<FSST>() else {
        return Ok(None);
    };
    let Some(memory) = ctx
        .session()
        .get_opt::<ProviderMemory>()
        .map(|v| v.memory.clone())
    else {
        return Ok(None);
    };
    decode_fsst(&array.into_owned(), ctx, &memory).map(Some)
}

fn decode_fsst(
    array: &FSSTArray,
    ctx: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
) -> VortexResult<ArrayRef> {
    vortex_ensure!(
        array.codes_bytes_handle().is_on_host(),
        "native FSST decoding requires host code bytes"
    );
    // Admit both integer trees before executing either. Their decoded owners
    // remain local to this call. A decoded validity mask can outlive the call.
    let scratch = add(
        integer_workspace(array.uncompressed_lengths(), 0)?.bytes,
        integer_workspace(array.codes_offsets(), 0)?.bytes,
    )?;
    let _scratch = crate::owned_buffers::reserve(memory, scratch)?;
    let lengths = decode_integer(array.uncompressed_lengths(), ctx, 0, None)?;
    let offsets = decode_integer(array.codes_offsets(), ctx, 0, None)?;
    let total = checked_lengths(&lengths)?;
    let code_len = checked_offsets(&offsets, array.codes_bytes_handle().len())?;
    vortex_ensure!(
        total <= code_len.checked_mul(8).ok_or_else(size_overflow)?,
        "native FSST decoded lengths exceed the symbol expansion bound"
    );
    // The pinned decoder trusts the declared allocation size and may panic on
    // an understated length. Validate each encoded row without decoding payload:
    // a matching total alone also permits incorrect boundaries between rows.
    checked_code_lengths(array, &lengths, &offsets)?;
    // Pinned canonical.rs requests total + 7 bytes and one 16-byte view per
    // row. Both BufferMut allocations request the preferred alignment slack.
    let view_bytes = capacity(mul(array.len(), 16)?)?;
    let bytes = add(capacity(add(total, 7)?)?, view_bytes)?;
    let mut data_credit = crate::owned_buffers::reserve(memory, bytes)?;
    let view_credit = Arc::new(
        data_credit
            .split(view_bytes)
            .map_err(|error| vortex_err!("{error}"))?,
    );
    let data_credit = Arc::new(data_credit);
    // Canonical offsets prevent the provider's legacy scalar-offset context
    // from decoding them again outside the admitted call.
    let slots = FSSTSlots {
        uncompressed_lengths: lengths.into_array(),
        codes_offsets: offsets.into_array(),
        codes_validity: array
            .codes_validity()
            .map(|bits| chunked::fixed_width::finish_validity(bits, array.len(), ctx, memory))
            .transpose()?,
    };
    let input = Array::<FSST>::try_from_parts(ArrayParts::new(
        FSST,
        array.dtype().clone(),
        array.len(),
        array.data().clone(),
        slots.into_slots(),
    ))?;
    let (decoded, step) = FSST::execute(input, ctx)?.into_parts();
    vortex_ensure!(
        matches!(step, ExecutionStep::Done),
        "native FSST provider did not finish canonical execution"
    );
    let output = decoded
        .as_opt::<VarBinView>()
        .ok_or_else(|| vortex_err!("native FSST provider did not produce a variable-width view"))?;
    let views = crate::owned_buffers::retain_shared_credit(
        output.views_handle().as_host().clone(),
        view_credit,
    );
    let buffers = output.data_buffers().iter().map(|buffer| {
        BufferHandle::new_host(crate::owned_buffers::retain_shared_credit(
            buffer.as_host().clone(),
            Arc::clone(&data_credit),
        ))
    });
    let retained = VarBinViewArray::try_from_parts(VarBinView::with_buffer_handles_in(
        output,
        BufferHandle::new_host(views),
        buffers,
        &ctx.host_allocator(),
    )?)?;
    retained.statistics().inherit_from(array.statistics());
    Ok(retained.into_array())
}

/// Sum the capacity of every potentially live integer output, including COW
/// replacements. Only non-null native integer trees with these reviewed decode
/// implementations are admitted; arbitrary expressions and caches are excluded.
struct IntegerWorkspace {
    bytes: u64,
    // Some native kernels mutate a child buffer, copying it when shared. Carry
    // its alignment as well as its row count through those possible copies.
    alignment: usize,
}

fn integer_workspace(array: &ArrayRef, depth: usize) -> VortexResult<IntegerWorkspace> {
    vortex_ensure!(
        depth < 24,
        "native FSST integer metadata exceeds the depth bound"
    );
    let DType::Primitive(ptype, _) = array.dtype() else {
        vortex_bail!("native FSST metadata requires native integer arrays");
    };
    vortex_ensure!(
        ptype.is_int() && !array.dtype().is_nullable() && array.is_host(),
        "native FSST metadata requires non-null integer arrays"
    );
    if array.encoding_id() == Cast.id() {
        return nullability_cast_workspace(array, depth).map(|(input, _)| input);
    }
    if array.encoding_id() == FillNull.id() {
        let fill = array.as_::<ScalarFn>();
        vortex_ensure!(
            fill.get_child(1).is::<Constant>(),
            "native FSST null fill requires a constant"
        );
        let (input, bitmap) = nullable_integer_workspace(fill.get_child(0), depth + 1)?;
        return Ok(IntegerWorkspace {
            bytes: add(
                add(input.bytes, bitmap)?,
                aligned_capacity(mul(array.len(), ptype.byte_width())?, input.alignment)?,
            )?,
            alignment: input.alignment,
        });
    }
    if let Some(primitive) = array.as_opt::<Primitive>() {
        return Ok(IntegerWorkspace {
            bytes: 0,
            alignment: primitive
                .data()
                .buffer_handle()
                .as_host()
                .alignment()
                .as_usize(),
        });
    }
    let rows = integer_decode_rows(array)?;
    let mut bytes = 0;
    let mut alignment = Alignment::DEFAULT_ALIGNMENT.as_usize();
    for child in array.slots().iter().flatten() {
        let child = integer_workspace(child, depth + 1)?;
        bytes = add(bytes, child.bytes)?;
        alignment = alignment.max(child.alignment);
    }
    let output = mul(rows, ptype.byte_width())?;
    bytes = add(bytes, aligned_capacity(output, alignment)?)?;
    if array.is::<BitPacked>() {
        // unpack_primitive_array finishes a PrimitiveBuilder with mem::take;
        // its empty replacement overlaps the decoded output until drop.
        bytes = add(bytes, capacity(0)?)?;
    }
    if (array.is::<Dict>() || array.is::<Filter>())
        && alignment > Alignment::DEFAULT_ALIGNMENT.as_usize()
    {
        // Fixed-width take first gathers at the preferred alignment, then may
        // copy to the source's stronger alignment while the first buffer lives.
        bytes = add(bytes, capacity(output)?)?;
    }
    if array.is::<Filter>() {
        bytes = add(bytes, capacity(mul(rows, 8)?)?)?;
    }
    if let Some(rle) = array.as_opt::<RLE>() {
        // The provider converts its chunk offsets into a separate Vec<u64>.
        bytes = add(bytes, mul(rle.values_idx_offsets().len(), 8)?)?;
    }
    if let Some(sparse) = array.as_opt::<Sparse>()
        && sparse.patches().offset() != 0
    {
        // Sliced sparse indices are shifted through a primitive/scalar
        // subtraction before the filled output is patched.
        let indices = sparse.patch_indices();
        bytes = add(
            bytes,
            aligned_capacity(
                mul(indices.len(), indices.dtype().as_ptype().byte_width())?,
                alignment,
            )?,
        )?;
    }
    Ok(IntegerWorkspace { bytes, alignment })
}

fn integer_decode_rows(array: &ArrayRef) -> VortexResult<usize> {
    if let Some(delta) = array.as_opt::<Delta>() {
        // A sliced Delta still allocates its complete padded child extent.
        Ok(delta.deltas().len())
    } else if let Some(rle) = array.as_opt::<RLE>() {
        // rle_decompress retains all touched 1024-value chunks behind a slice.
        let end = rle
            .offset()
            .checked_add(array.len())
            .ok_or_else(size_overflow)?;
        let chunks = end.div_ceil(1024) - rle.offset() / 1024;
        chunks.checked_mul(1024).ok_or_else(size_overflow)
    } else if array.is::<Constant>()
        || array.is::<BitPacked>()
        || array.is::<FoR>()
        || array.is::<ZigZag>()
        || array.is::<Dict>()
        || array.is::<Sparse>()
        || array.is::<RunEnd>()
        || array.is::<Sequence>()
        || array.is::<Filter>()
        || array.is::<Slice>()
    {
        Ok(array.len())
    } else {
        vortex_bail!(
            "native FSST metadata decoder {} has no admitted allocation bound",
            array.encoding_id()
        );
    }
}

/// FSST take fills null selected lengths with zero. Admit its native nullable
/// primitive/dictionary/masked intermediate, including the index fill and both bitmap
/// negation / copy-on-write overlaps. Other nullable decoder trees stay explicit.
fn nullable_integer_workspace(
    array: &ArrayRef,
    depth: usize,
) -> VortexResult<(IntegerWorkspace, u64)> {
    vortex_ensure!(
        depth < 24,
        "native FSST integer metadata exceeds the depth bound"
    );
    vortex_ensure!(
        array.dtype().is_int() && array.is_host(),
        "native FSST null fill requires host integers"
    );
    if !array.dtype().is_nullable() {
        return integer_workspace(array, depth).map(|workspace| (workspace, 0));
    }
    if array.encoding_id() == Cast.id() {
        return nullability_cast_workspace(array, depth);
    }
    if let Some(primitive) = array.as_opt::<Primitive>() {
        return Ok((
            IntegerWorkspace {
                bytes: 0,
                alignment: primitive
                    .data()
                    .buffer_handle()
                    .as_host()
                    .alignment()
                    .as_usize()
                    .max(Alignment::DEFAULT_ALIGNMENT.as_usize()),
            },
            primitive_validity_copy_bytes(array)?,
        ));
    }
    if array.is::<Constant>() {
        return Ok((
            IntegerWorkspace {
                bytes: capacity(mul(array.len(), array.dtype().as_ptype().byte_width())?)?,
                alignment: Alignment::DEFAULT_ALIGNMENT.as_usize(),
            },
            0,
        ));
    }
    if let Some(masked) = array.as_opt::<Masked>() {
        let (mut input, _) = nullable_integer_workspace(masked.child(), depth + 1)?;
        input.alignment = input.alignment.max(Alignment::DEFAULT_ALIGNMENT.as_usize());
        // Masked requires an all-valid child. Replacing its validity on a
        // canonical primitive borrows both buffers; only the later null fill
        // copies/inverts the outer bitmap, including retained slice overhang.
        return Ok((input, primitive_validity_copy_bytes(array)?));
    }
    let Some(dict) = array.as_opt::<Dict>() else {
        vortex_bail!(
            "native FSST nullable metadata decoder {} has no admitted allocation bound",
            array.encoding_id()
        );
    };
    let codes = dict.codes();
    let (code_workspace, bitmap) = nullable_integer_workspace(codes, depth + 1)?;
    let values = integer_workspace(dict.values(), depth + 1)?;
    let code_alignment = code_workspace
        .alignment
        .max(Alignment::DEFAULT_ALIGNMENT.as_usize());
    let alignment = values
        .alignment
        .max(Alignment::DEFAULT_ALIGNMENT.as_usize());
    let output = mul(array.len(), array.dtype().as_ptype().byte_width())?;
    let mut bytes = add(
        add(values.bytes, code_workspace.bytes)?,
        aligned_capacity(output, alignment)?,
    )?;
    if alignment > Alignment::DEFAULT_ALIGNMENT.as_usize() {
        bytes = add(bytes, capacity(output)?)?;
    }
    // Fixed-width take fills null codes before gathering. The original codes
    // remain shared, so include their replacement buffer and validity inversion.
    bytes = add(
        bytes,
        aligned_capacity(
            mul(codes.len(), codes.dtype().as_ptype().byte_width())?,
            code_alignment,
        )?,
    )?;
    bytes = add(bytes, bitmap)?;
    Ok((IntegerWorkspace { bytes, alignment }, bitmap))
}

fn nullability_cast_workspace(
    array: &ArrayRef,
    depth: usize,
) -> VortexResult<(IntegerWorkspace, u64)> {
    let cast = array.as_::<ScalarFn>();
    let child = cast.get_child(0);
    vortex_ensure!(
        child.dtype().as_nonnullable() == array.dtype().as_nonnullable(),
        "native FSST metadata admits only nullability casts"
    );
    // Native primitive nullability casts reuse value/validity buffers and
    // check nulls before removing nullability. Value-changing casts stay out.
    nullable_integer_workspace(child, depth + 1)
}

fn primitive_validity_copy_bytes(array: &ArrayRef) -> VortexResult<u64> {
    match array.validity()? {
        Validity::Array(validity) => {
            vortex_ensure!(
                validity.is::<Bool>() && validity.is_host(),
                "native FSST nullable metadata requires a canonical validity bitmap"
            );
            // BitBuffer::not copies its complete byte buffer with the default
            // alignment, including when the source has stronger alignment.
            // A sliced bitmap may retain more bytes than ceil(rows/8).
            capacity(u64::try_from(validity.buffers()[0].len()).map_err(|_| size_overflow())?)
        }
        Validity::NonNullable | Validity::AllValid | Validity::AllInvalid => Ok(0),
    }
}

/// Execute only the pre-admitted integer tree. Preparing its children prevents
/// filter pushdown from creating unreviewed decoder trees or persistent mask
/// caches during this scratch-only operation.
fn decode_integer(
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
    depth: usize,
    cancellation: Option<&CancellationToken>,
) -> VortexResult<PrimitiveArray> {
    vortex_ensure!(
        depth < 24,
        "native FSST integer metadata exceeds the depth bound"
    );
    if let Some(primitive) = array.as_opt::<Primitive>() {
        return Ok(primitive.into_owned());
    }
    if array.encoding_id() == Cast.id() {
        let cast = array.as_::<ScalarFn>();
        let child = decode_integer(cast.get_child(0), ctx, depth + 1, cancellation)?;
        return Cast::try_new(child.into_array(), array.dtype().clone())?
            .into_array()
            .execute::<PrimitiveArray>(ctx);
    }
    if array.encoding_id() == FillNull.id() {
        let fill = array.as_::<ScalarFn>();
        let input = decode_integer(fill.get_child(0), ctx, depth + 1, cancellation)?;
        return FillNull::try_new(input.into_array(), fill.get_child(1).clone())?
            .into_array()
            .execute::<PrimitiveArray>(ctx);
    }
    if let Some(masked) = array.as_opt::<Masked>() {
        let child = decode_integer(masked.child(), ctx, depth + 1, cancellation)?;
        // The native Masked invariant guarantees an all-valid child. Attach
        // its reviewed canonical mask directly, avoiding a lazy validity AND
        // and its unadmitted execution/cache paths.
        return Ok(PrimitiveArray::from_byte_buffer(
            child.buffer_handle().as_host().clone(),
            child.ptype(),
            masked.masked_validity(),
        ));
    }
    if let Some(filter) = array.as_opt::<Filter>() {
        let child = decode_integer(filter.child(), ctx, depth + 1, cancellation)?;
        // Mask::iter reads the existing bits without filling shared lazy index
        // or range caches. Keep this temporary selection local to the decode.
        let mut indices = BufferMut::<u64>::with_capacity(array.len());
        for (row, keep) in filter.data().filter_mask().iter().enumerate() {
            if keep {
                indices.push(u64::try_from(row).map_err(|_| size_overflow())?);
            }
        }
        return child
            .into_array()
            .take(PrimitiveArray::new(indices.freeze(), Validity::NonNullable).into_array())?
            .execute::<PrimitiveArray>(ctx);
    }
    if let Some(dict) = array.as_opt::<Dict>() {
        // A fixed-width take requires every live index to be in bounds.
        // Check decoded codes before the gather, including nested metadata
        // dictionaries. Never inspect a masked position as a live index.
        let codes = decode_integer(dict.codes(), ctx, depth + 1, cancellation)?;
        let valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
        let len = dict.values().len();
        match_each_integer_ptype!(codes.ptype(), |P| {
            for (block, values) in codes.as_slice::<P>().chunks(1024).enumerate() {
                if let Some(token) = cancellation {
                    token
                        .check()
                        .map_err(|error| vortex_err!(External: error))?;
                }
                for (row, code) in values.iter().enumerate() {
                    vortex_ensure!(
                        !valid.value(block * 1024 + row)
                            || usize::try_from(i128::from(*code)).is_ok_and(|i| i < len),
                        "native integer metadata index exceeds dictionary"
                    );
                }
            }
        });
        return decode_integer(dict.values(), ctx, depth + 1, cancellation)?
            .into_array()
            .take(codes.into_array())?
            .execute::<PrimitiveArray>(ctx);
    }
    macro_rules! execute {
        ($($encoding:ident),+ $(,)?) => {
            $(if let Some(typed) = array.as_opt::<$encoding>() {
                return decode_integer_encoding($encoding, typed, ctx, depth, cancellation);
            })+
        };
    }
    execute!(
        Constant, BitPacked, Delta, FoR, ZigZag, Sparse, RunEnd, RLE, Sequence, Slice
    );
    vortex_bail!(
        "native FSST metadata decoder {} has no admitted allocation bound",
        array.encoding_id()
    )
}

fn decode_integer_encoding<V: ArrayVTable>(
    vtable: V,
    array: ArrayView<'_, V>,
    ctx: &mut ExecutionCtx,
    depth: usize,
    cancellation: Option<&CancellationToken>,
) -> VortexResult<PrimitiveArray> {
    let slots = array
        .as_ref()
        .slots()
        .iter()
        .map(|child| {
            child
                .as_ref()
                .map(|child| {
                    decode_integer(child, ctx, depth + 1, cancellation).map(IntoArray::into_array)
                })
                .transpose()
        })
        .collect::<VortexResult<ArraySlots>>()?;
    Array::<V>::try_from_parts(ArrayParts::new(
        vtable,
        array.dtype().clone(),
        array.len(),
        array.data().clone(),
        slots,
    ))?
    .into_array()
    .execute::<PrimitiveArray>(ctx)
}

fn checked_lengths(lengths: &PrimitiveArray) -> VortexResult<u64> {
    match_each_integer_ptype!(lengths.ptype(), |P| {
        lengths
            .as_slice::<P>()
            .iter()
            .try_fold(0u64, |total, value| {
                let value = nonnegative(*value, "length")?;
                vortex_ensure!(
                    i32::try_from(value).is_ok(),
                    "native FSST value exceeds the view length bound"
                );
                add(total, value)
            })
    })
}

fn checked_offsets(offsets: &PrimitiveArray, code_bytes: usize) -> VortexResult<u64> {
    match_each_integer_ptype!(offsets.ptype(), |P| {
        let mut first = None;
        let mut previous = 0u64;
        for value in offsets.as_slice::<P>() {
            let value = nonnegative(*value, "offset")?;
            vortex_ensure!(
                value >= previous && value <= code_bytes as u64,
                "native FSST offsets are not ordered within the code buffer"
            );
            first.get_or_insert(value);
            previous = value;
        }
        let first = first.ok_or_else(|| vortex_err!("native FSST offsets are empty"))?;
        Ok(previous - first)
    })
}

fn checked_code_lengths(
    array: &FSSTArray,
    lengths: &PrimitiveArray,
    offsets: &PrimitiveArray,
) -> VortexResult<()> {
    vortex_ensure!(
        lengths.len().checked_add(1) == Some(offsets.len()),
        "native FSST row lengths and offsets have inconsistent counts"
    );
    let codes = array.codes_bytes_handle().as_host().as_slice();
    let symbols = array.symbol_lengths();
    match_each_integer_ptype!(offsets.ptype(), |O| {
        match_each_integer_ptype!(lengths.ptype(), |L| {
            for (row, (range, expected)) in offsets
                .as_slice::<O>()
                .windows(2)
                .zip(lengths.as_slice::<L>())
                .enumerate()
            {
                let start = usize::try_from(nonnegative(range[0], "offset")?)
                    .map_err(|_| size_overflow())?;
                let end = usize::try_from(nonnegative(range[1], "offset")?)
                    .map_err(|_| size_overflow())?;
                let codes = codes
                    .get(start..end)
                    .ok_or_else(|| vortex_err!("native FSST row offsets exceed the code buffer"))?;
                checked_code_row(codes, symbols, nonnegative(*expected, "length")?, row)?;
            }
            Ok(())
        })
    })
}

fn checked_code_row(codes: &[u8], symbols: &[u8], expected: u64, row: usize) -> VortexResult<()> {
    visit_code_row(codes, symbols, expected, row, |_, _, _| Ok(()))
}

/// Check the original symbol/escape stream before each bounded write.
/// The validation-only decoder uses the same walker with no output.
fn visit_code_row(
    codes: &[u8],
    symbols: &[u8],
    expected: u64,
    row: usize,
    mut visit: impl FnMut(u8, Option<u8>, u64) -> VortexResult<()>,
) -> VortexResult<()> {
    let mut codes = codes.iter();
    let mut actual = 0u64;
    while let Some(&code) = codes.next() {
        let escaped =
            if code == u8::MAX {
                Some(*codes.next().ok_or_else(|| {
                    vortex_err!("native FSST row {row} ends with a truncated escape")
                })?)
            } else {
                None
            };
        let bytes = if escaped.is_some() {
            1
        } else {
            u64::from(*symbols.get(usize::from(code)).ok_or_else(|| {
                vortex_err!("native FSST code {code} has no populated symbol at row {row}")
            })?)
        };
        actual = add(actual, bytes)?;
        vortex_ensure!(
            actual <= expected,
            "native FSST row length disagrees with encoded payload at row {row}"
        );
        visit(code, escaped, bytes)?;
    }
    vortex_ensure!(
        actual == expected,
        "native FSST row length disagrees with encoded payload at row {row}"
    );
    Ok(())
}

fn size_overflow() -> vortex::error::VortexError {
    vortex_err!("native decoder allocation size overflow")
}
fn nonnegative<T: TryInto<u64>>(value: T, name: &str) -> VortexResult<u64> {
    value
        .try_into()
        .map_err(|_| vortex_err!("native FSST {name} is negative"))
}
fn add(a: u64, b: u64) -> VortexResult<u64> {
    a.checked_add(b).ok_or_else(size_overflow)
}
fn mul(a: usize, b: usize) -> VortexResult<u64> {
    a.checked_mul(b)
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(size_overflow)
}
fn capacity(bytes: u64) -> VortexResult<u64> {
    aligned_capacity(bytes, Alignment::DEFAULT_ALIGNMENT.as_usize())
}
fn aligned_capacity(bytes: u64, alignment: usize) -> VortexResult<u64> {
    usize::try_from(bytes)
        .ok()
        .and_then(|bytes| bytes.checked_add(alignment))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(size_overflow)
}

#[cfg(test)]
#[path = "native_provider_memory_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "native_provider_builder_tests.rs"]
mod builder_tests;

#[cfg(test)]
#[path = "native_provider_dictionary_tests.rs"]
mod dictionary_tests;

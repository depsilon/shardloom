//! Reuse immutable Vortex string metadata across sparse, checked takes.
//! Neither an offset nor a successful prior lookup certifies any other row.

use super::{
    ArrayRef, BitPacked, Constant, Dict, ExecutionCtx, FSST, FSSTArray, FoR, Primitive,
    PrimitiveArray, Slice, VortexResult, decode_integer, integer_workspace, size_overflow,
    visit_code_row, vortex_ensure, vortex_err,
};
use crate::owned_buffers::has_headroom;
use crate::resident_session::NativeExecutionContext;
use shardloom_exec::live_memory::MemoryLease;
use vortex::{
    array::{
        dtype::{DType, Nullability},
        match_each_integer_ptype,
    },
    buffer::BufferMut,
    encodings::fsst::FSSTArraySlotsExt as _,
};
use vortex_onpair::{DictionaryView as _, OnPair, OnPairArraySlotsExt as _, OnPairDictionary};

enum Encoding {
    Symbols(FSSTArray),
    Tokens {
        dictionary: OnPairDictionary,
        codes: PrimitiveArray,
    },
}

/// The retained segment owns the array. The extra handle proves this is the
/// same field and slice even if a different projection asks for the slot.
pub(crate) struct Prepared {
    source: ArrayRef,
    offsets: PrimitiveArray,
    lengths: PrimitiveArray,
    encoding: Encoding,
    _lease: MemoryLease,
}

fn metadata_bytes(input: &ArrayRef) -> Option<u64> {
    if input.len() > 1 << 20
        || !(input.is::<Primitive>()
            || input.is::<Constant>()
            || input.is::<BitPacked>()
            || input.is::<FoR>()
            || input.is::<Dict>()
            || input.is::<Slice>())
    {
        return None;
    }
    // The same receive-side decoder bounds narrow widths, slice alignment,
    // patches and temporary allocations. Leave other trees on native take.
    integer_workspace(input, 0).ok().map(|work| work.bytes)
}

fn position(array: &PrimitiveArray, row: usize) -> VortexResult<usize> {
    vortex_ensure!(row < array.len(), "selected text coordinate out of bounds");
    match_each_integer_ptype!(array.ptype(), |P| {
        usize::try_from(i128::from(array.as_slice::<P>()[row]))
            .map_err(|_| vortex_err!("invalid selected text coordinate"))
    })
}

impl Prepared {
    pub(crate) fn supports(array: &ArrayRef) -> bool {
        (array.is::<FSST>() || array.is::<OnPair>())
            && matches!(array.dtype(), DType::Utf8(Nullability::NonNullable))
            && (1..=65_536).contains(&array.len())
    }

    pub(crate) fn bind(
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
        context: &NativeExecutionContext<'_>,
        participants: usize,
    ) -> shardloom_core::Result<Option<Box<Self>>> {
        context.check_cancelled()?;
        let memory = context.memory();
        if !Self::supports(array)
            || !array.is_host()
            || !array.validity().is_ok_and(|v| v.definitely_no_nulls())
        {
            return Ok(None);
        }
        let fsst = array.as_opt::<FSST>();
        let tokens = array.as_opt::<OnPair>();
        let (offsets, lengths) = if let Some(a) = &fsst {
            (a.codes_offsets(), a.uncompressed_lengths())
        } else if let Some(a) = &tokens {
            (a.codes_offsets(), a.uncompressed_lengths())
        } else {
            return Ok(None);
        };
        if lengths.len() != array.len() || offsets.len() != array.len() + 1 {
            return Ok(None);
        }
        let charge = || {
            let mut bytes = u64::try_from(size_of::<Self>())
                .ok()?
                .checked_add(metadata_bytes(offsets)?)?
                .checked_add(metadata_bytes(lengths)?)?;
            if let Some(a) = &tokens {
                let table = a.dict_offsets();
                if table.len() > 65_537 {
                    return None;
                }
                bytes = bytes
                    .checked_add(metadata_bytes(a.codes())?)?
                    .checked_add(metadata_bytes(table)?)?
                    .checked_add(super::capacity(super::mul(table.len(), 4).ok()?).ok()?)?;
            }
            Some(bytes)
        };
        let Some(bytes) = charge() else {
            return Ok(None);
        };
        if !has_headroom(memory, bytes.saturating_mul(participants as u64)) {
            return Ok(None);
        }
        let Some(lease) = memory.try_reserve(bytes)? else {
            return Ok(None);
        };
        let bind = || -> VortexResult<Self> {
            let offsets = decode_integer(offsets, ctx, 0, Some(context.cancellation()))?;
            let lengths = decode_integer(lengths, ctx, 0, Some(context.cancellation()))?;
            let encoding = if let Some(a) = fsst {
                Encoding::Symbols(a.into_owned())
            } else {
                let a = tokens.expect("admitted token array");
                let codes = decode_integer(a.codes(), ctx, 0, Some(context.cancellation()))?;
                let table = decode_integer(a.dict_offsets(), ctx, 0, Some(context.cancellation()))?;
                let mut widened = BufferMut::<u32>::with_capacity(table.len());
                match_each_integer_ptype!(table.ptype(), |P| {
                    for &value in table.as_slice::<P>() {
                        widened
                            .push(u32::try_from(i128::from(value)).map_err(|_| size_overflow())?);
                    }
                });
                let offsets = widened.freeze();
                let dictionary =
                    OnPairDictionary::try_new(a.dict_bytes_handle().as_host().clone(), offsets)?;
                Encoding::Tokens { dictionary, codes }
            };
            Ok(Self {
                source: array.clone(),
                offsets,
                lengths,
                encoding,
                _lease: lease,
            })
        };
        // Optional metadata cannot reject a row outside the requested set.
        // On an unproved layout the original native take remains authoritative.
        let prepared = bind();
        context.check_cancelled()?;
        let Ok(prepared) = prepared else {
            return Ok(None);
        };
        Ok(Some(Box::new(prepared)))
    }

    pub(crate) fn owns(&self, source: &ArrayRef) -> bool {
        ArrayRef::ptr_eq(&self.source, source)
    }

    fn range(&self, row: usize) -> VortexResult<std::ops::Range<usize>> {
        vortex_ensure!(row < self.source.len(), "selected text row out of bounds");
        let start = position(&self.offsets, row)?;
        let end = position(&self.offsets, row + 1)?;
        let extent = match &self.encoding {
            Encoding::Symbols(array) => array.codes_bytes_handle().len(),
            Encoding::Tokens { codes, .. } => codes.len(),
        };
        vortex_ensure!(
            start <= end && end <= extent,
            "invalid selected text offsets"
        );
        Ok(start..end)
    }

    pub(crate) fn length(&self, row: usize) -> VortexResult<usize> {
        let n = self.range(row)?.len();
        let length = position(&self.lengths, row)?;
        let max = match &self.encoding {
            Encoding::Symbols(_) => 8,
            Encoding::Tokens { .. } => vortex_onpair::MAX_TOKEN_SIZE,
        };
        vortex_ensure!(
            length <= n.saturating_mul(max) && i32::try_from(length).is_ok(),
            "selected text length exceeds the encoded extent"
        );
        Ok(length)
    }

    pub(crate) fn write(&self, row: usize, target: &mut [u8]) -> VortexResult<()> {
        let range = self.range(row)?;
        let length = target.len();
        let mut written = 0;
        let mut append = |bytes: &[u8]| -> VortexResult<()> {
            let end = written + bytes.len();
            let out = target
                .get_mut(written..end)
                .ok_or_else(|| vortex_err!("selected text exceeds its declared length"))?;
            out.copy_from_slice(bytes);
            written = end;
            Ok(())
        };
        match &self.encoding {
            Encoding::Symbols(array) => {
                let codes = &array.codes_bytes_handle().as_host().as_slice()[range];
                let symbols = array.symbols();
                visit_code_row(
                    codes,
                    array.symbol_lengths(),
                    length as u64,
                    row,
                    |code, literal, len| {
                        if let Some(byte) = literal {
                            append(&[byte])
                        } else {
                            let value = symbols[usize::from(code)].to_u64().to_le_bytes();
                            append(
                                value
                                    .get(..usize::try_from(len).map_err(|_| size_overflow())?)
                                    .ok_or_else(|| vortex_err!("invalid FSST symbol width"))?,
                            )
                        }
                    },
                )?;
            }
            Encoding::Tokens { dictionary, codes } => {
                let dict = dictionary.as_view();
                // OnPair may narrow the integer storage of its tokens.
                // Keep the admitted width and check only referenced codes.
                match_each_integer_ptype!(codes.ptype(), |P| {
                    for &code in &codes.as_slice::<P>()[range] {
                        let code = u16::try_from(i128::from(code))
                            .map_err(|_| vortex_err!("invalid selected text token"))?;
                        vortex_ensure!(
                            usize::from(code) < dict.num_tokens(),
                            "selected text code exceeds dictionary"
                        );
                        append(dict.token(code))?;
                    }
                });
            }
        }
        vortex_ensure!(
            written == target.len(),
            "selected text differs from its declared length"
        );
        std::str::from_utf8(target).map_err(|err| vortex_err!("invalid selected UTF-8: {err}"))?;
        Ok(())
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom to suspend ordered child reads during native deserialization.

//! [`ArrayPlugin`] implementation for [`Chunked`].

use itertools::Itertools;
use smallvec::SmallVec;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure_eq;
use vortex_error::vortex_err;
use vortex_session::VortexSession;

use super::validate_chunk_offsets;
use crate::Array;
use crate::ArrayDeserialization;
use crate::ArrayId;
use crate::ArrayParts;
use crate::ArrayPlugin;
use crate::ArrayRef;
use crate::ArraySerialization;
use crate::IntoArray;
use crate::VTable;
use crate::VortexSessionExecute;
use crate::arrays::Chunked;
use crate::arrays::PrimitiveArray;
use crate::arrays::chunked::ChunkedData;
use crate::arrays::chunked::array::ChunkedSlots;
use crate::dtype::DType;
use crate::dtype::Nullability;
use crate::dtype::PType;

impl ArrayPlugin for Chunked {
    fn id(&self) -> ArrayId {
        VTable::id(self)
    }

    fn serialize(
        &self,
        array: &ArrayRef,
        _session: &VortexSession,
    ) -> VortexResult<Option<ArraySerialization>> {
        vortex_ensure_eq!(
            array.encoding_id(),
            ArrayPlugin::id(self),
            "Chunked plugin cannot serialize an array of another encoding",
        );
        Ok(Some(ArraySerialization::from_array(
            ArrayPlugin::id(self),
            array,
            vec![],
        )))
    }

    fn deserialize(
        &self,
        parts: ArrayDeserialization<'_>,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        let children = crate::serde::SynchronousArrayChildren::new(parts.children);
        crate::serde::finish_deserialize(self.deserialize_async(
            ArrayDeserialization {
                children: &children,
                ..parts
            },
            session,
        ))
    }

    fn deserialize_async<'a>(
        &'a self,
        parts: ArrayDeserialization<'a>,
        session: &'a VortexSession,
    ) -> crate::serde::DeserializeFuture<'a, ArrayRef> {
        Box::pin(async move {
            vortex_ensure_eq!(
                parts.serialized_id,
                ArrayPlugin::id(self),
                "Chunked plugin does not recognize the serialized ID",
            );
            let ArrayDeserialization {
                dtype,
                len,
                metadata,
                children,
                ..
            } = parts;
            if !metadata.is_empty() {
                vortex_bail!(
                    "ChunkedArray expects empty metadata, got {} bytes",
                    metadata.len()
                );
            }
            if children.is_empty() {
                vortex_bail!("Chunked array needs at least one child");
            }

            let nchunks = children.len() - 1;
            let chunk_offsets = children.get_async(
                ChunkedSlots::CHUNK_OFFSETS,
                &DType::Primitive(PType::U64, Nullability::NonNullable),
                nchunks + 1,
            ).await?;
            let mut ctx = session.create_execution_ctx();
            let chunk_offsets_buf = chunk_offsets
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .to_buffer::<u64>();
            let chunk_offsets_usize = chunk_offsets_buf
                .iter()
                .copied()
                .map(|offset| {
                    usize::try_from(offset)
                        .map_err(|_| vortex_err!("chunk offset {offset} exceeds usize range"))
                })
                .collect::<VortexResult<Vec<_>>>()?;
            // Validate the complete offset table before deriving any child lengths.
            validate_chunk_offsets(&chunk_offsets_usize, children.len(), len)?;
            let mut slots = SmallVec::with_capacity(children.len());
            slots.push(Some(chunk_offsets));
            for (idx, (start, end)) in chunk_offsets_usize
                .iter()
                .copied()
                .tuple_windows()
                .enumerate()
            {
                let chunk_len = end - start;
                slots.push(Some(children.get_async(
                    idx + ChunkedSlots::CHUNKS_OFFSET,
                    dtype,
                    chunk_len,
                ).await?));
            }

            Ok(Array::try_from_parts(ArrayParts::new(
                self.clone(),
                dtype.clone(),
                len,
                ChunkedData::new(chunk_offsets_usize),
                slots,
            ))?
            .into_array())
        })
    }
}

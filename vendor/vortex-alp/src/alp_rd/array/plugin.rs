// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom to suspend ordered child reads during native deserialization.

//! [`ArrayPlugin`] implementation for [`ALPRD`].

use itertools::Itertools;
use prost::Message;
use vortex_array::Array;
use vortex_array::ArrayDeserialization;
use vortex_array::ArrayId;
use vortex_array::ArrayParts;
use vortex_array::ArrayPlugin;
use vortex_array::ArrayRef;
use vortex_array::ArraySerialization;
use vortex_array::IntoArray;
use vortex_array::VTable;
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DType;
use vortex_array::dtype::Nullability;
use vortex_array::dtype::PType;
use vortex_array::patches::Patches;
use vortex_buffer::Buffer;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure_eq;
use vortex_error::vortex_err;
use vortex_session::VortexSession;

use super::ALPRD;
use super::ALPRDArrayExt;
use super::ALPRDArraySlotsExt;
use super::ALPRDData;
use super::ALPRDMetadata;

impl ArrayPlugin for ALPRD {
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
            "ALPRD plugin cannot serialize an array of another encoding",
        );
        let array = array.as_::<ALPRD>();
        let dict = array
            .left_parts_dictionary()
            .iter()
            .map(|&i| i as u32)
            .collect::<Vec<_>>();

        let metadata = ALPRDMetadata {
            right_bit_width: array.right_bit_width() as u32,
            dict_len: array.left_parts_dictionary().len() as u32,
            dict,
            left_parts_ptype: array.left_parts().dtype().as_ptype() as i32,
            patches: array
                .left_parts_patches()
                .map(|p| p.to_metadata(array.len(), p.dtype()))
                .transpose()?,
        }
        .encode_to_vec();
        Ok(Some(ArraySerialization::from_array(
            ArrayPlugin::id(self),
            array.array(),
            metadata,
        )))
    }

    fn deserialize(
        &self,
        parts: ArrayDeserialization<'_>,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        let children = vortex_array::serde::SynchronousArrayChildren::new(parts.children);
        vortex_array::serde::finish_deserialize(self.deserialize_async(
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
    ) -> vortex_array::serde::DeserializeFuture<'a, ArrayRef> {
        Box::pin(async move {
            vortex_ensure_eq!(
                parts.serialized_id,
                ArrayPlugin::id(self),
                "ALPRD plugin does not recognize the serialized ID",
            );
            let ArrayDeserialization {
                dtype,
                len,
                metadata,
                children,
                ..
            } = parts;
            let metadata = ALPRDMetadata::decode(metadata)?;
            let left_parts_ptype = metadata.get_left_parts_ptype()?;
            if children.len() < 2 {
                vortex_bail!(
                    "Expected at least 2 children for ALPRD encoding, found {}",
                    children.len()
                );
            }

            // Stored metadata is untrusted: dict_len must stay within the stored entries.
            if metadata.dict_len as usize > metadata.dict.len() {
                vortex_bail!(
                    "ALP-RD dictionary length {} exceeds the {} stored entries",
                    metadata.dict_len,
                    metadata.dict.len()
                );
            }

            let left_parts_dtype = DType::Primitive(left_parts_ptype, dtype.nullability());
            let left_parts = children.get_async(0, &left_parts_dtype, len).await?;
            let left_parts_dictionary: Buffer<u16> = metadata.dict.as_slice()
                [0..metadata.dict_len as usize]
                .iter()
                .map(|&i| {
                    u16::try_from(i)
                        .map_err(|_| vortex_err!("left_parts_dictionary code {i} does not fit in u16"))
                })
                .try_collect()?;

            let right_parts_dtype = match &dtype {
                DType::Primitive(PType::F32, _) => {
                    DType::Primitive(PType::U32, Nullability::NonNullable)
                }
                DType::Primitive(PType::F64, _) => {
                    DType::Primitive(PType::U64, Nullability::NonNullable)
                }
                _ => vortex_bail!("Expected f32 or f64 dtype, got {:?}", dtype),
            };
            let right_parts = children.get_async(1, &right_parts_dtype, len).await?;

            let left_parts_patches = if let Some(p) = metadata.patches {
                let indices = children.get_async(2, &p.indices_dtype()?, p.len()?).await?;
                let values = children.get_async(3, &left_parts_dtype.as_nonnullable(), p.len()?).await?;
                // Older files have no fifth child.
                let chunk_offsets = if let Some(dtype) = p.chunk_offsets_dtype()? {
                    Some(children.get_async(4, &dtype, usize::try_from(p.chunk_offsets_len())?).await?)
                } else {
                    None
                };
                Some(Patches::from_metadata(
                    len, &p, indices, values, chunk_offsets, &mut session.create_execution_ctx(),
                )?)
            } else {
                None
            };
            let slots = ALPRDData::make_slots(&left_parts, &right_parts, left_parts_patches.as_ref());
            let data = ALPRDData::new(
                left_parts_dictionary,
                u8::try_from(metadata.right_bit_width).map_err(|_| {
                    vortex_err!(
                        "right_bit_width {} out of u8 range",
                        metadata.right_bit_width
                    )
                })?,
                left_parts_patches,
            );
            Ok(Array::try_from_parts(ArrayParts::new(
                self.clone(),
                dtype.clone(),
                len,
                data,
                slots,
            ))?
            .into_array())
        })
    }
}

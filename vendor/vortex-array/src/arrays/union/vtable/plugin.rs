// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom to suspend ordered child reads during native deserialization.

//! [`ArrayPlugin`] implementation for [`Union`].

use prost::Message;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure;
use vortex_error::vortex_ensure_eq;
use vortex_session::VortexSession;

use crate::Array;
use crate::ArrayDeserialization;
use crate::ArrayId;
use crate::ArrayPlugin;
use crate::ArrayRef;
use crate::ArraySerialization;
use crate::IntoArray;
use crate::VTable;
use crate::arrays::Union;
use crate::arrays::union::UnionSlots;
use crate::arrays::union::array::make_union_parts;
use crate::arrays::union::union_type_ids_dtype;
use crate::dtype::DType;

/// Serialized metadata for `vortex.union`, which has no fields yet and encodes to zero bytes.
///
/// Readers decode it as a protobuf message, so a later writer can add a field describing an
/// appended child that old readers may safely ignore.
#[derive(Clone, prost::Message)]
struct UnionMetadata {}

impl ArrayPlugin for Union {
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
            "Union plugin cannot serialize an array of another encoding",
        );
        Ok(Some(ArraySerialization::from_array(
            ArrayPlugin::id(self),
            array,
            UnionMetadata {}.encode_to_vec(),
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
        _session: &'a VortexSession,
    ) -> crate::serde::DeserializeFuture<'a, ArrayRef> {
        Box::pin(async move {
            vortex_ensure_eq!(
                parts.serialized_id,
                ArrayPlugin::id(self),
                "Union plugin does not recognize the serialized ID",
            );
            let ArrayDeserialization {
                dtype,
                len,
                metadata,
                buffers,
                children,
                ..
            } = parts;
            UnionMetadata::decode(metadata)?;
            vortex_ensure!(buffers.is_empty(), "UnionArray expects no buffers");
            let DType::Union(variants, nullability) = dtype else {
                vortex_bail!("Expected union dtype, found {dtype}")
            };
            let required_children = UnionSlots::CHILDREN_OFFSET + variants.len();
            vortex_ensure!(
                children.len() >= required_children,
                "UnionArray expects at least {required_children} children, got {}",
                children.len()
            );

            let type_ids = children.get_async(
                UnionSlots::TYPE_IDS,
                &union_type_ids_dtype(*nullability),
                len,
            ).await?;
            let mut sparse_children = Vec::with_capacity(variants.len());
            for (index, dtype) in variants.variants().enumerate() {
                sparse_children.push(children.get_async(UnionSlots::CHILDREN_OFFSET + index, &dtype, len).await?);
            }

            Ok(Array::try_from_parts(make_union_parts(
                type_ids,
                variants.clone(),
                sparse_children,
            ))?
            .into_array())
        })
    }
}

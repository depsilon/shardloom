// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom to suspend ordered child reads during native deserialization.

//! [`ArrayPlugin`] implementation for [`Zstd`].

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
use vortex_array::smallvec::smallvec;
use vortex_array::validity::Validity;
use vortex_array::vtable::validity_to_child;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure_eq;
use vortex_session::VortexSession;

use crate::Zstd;
use crate::ZstdData;
use crate::metadata_resources::FrameStorage;
use vortex_array::memory::HostMemorySessionExt;

impl ArrayPlugin for Zstd {
    fn id(&self) -> ArrayId {
        VTable::id(self)
    }

    fn serialize(
        &self,
        array: &ArrayRef,
        session: &VortexSession,
    ) -> VortexResult<Option<ArraySerialization>> {
        vortex_ensure_eq!(
            array.encoding_id(),
            ArrayPlugin::id(self),
            "Zstd plugin cannot serialize an array of another encoding",
        );
        let array = array.as_::<Zstd>();
        if array.slice_start() == 0 && array.slice_stop() == array.unsliced_n_rows() {
            return Ok(Some(ArraySerialization::from_array(
                ArrayPlugin::id(self),
                array.array(),
                array.storage.metadata.encode_to_vec(),
            )));
        }

        // The frozen `vortex.zstd` wire format does not carry slice bounds, so compact a sliced
        // array into an unsliced node holding only its logical rows and validity.
        let mut ctx = session.create_execution_ctx();
        let compacted = Zstd::compact_slice(array, &mut ctx)?;
        Ok(Some(ArraySerialization::from_array(
            ArrayPlugin::id(self),
            compacted.as_array(),
            compacted.storage.metadata.encode_to_vec(),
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
                "Zstd plugin does not recognize the serialized ID",
            );
            let ArrayDeserialization {
                dtype,
                len,
                metadata,
                buffers,
                children,
                ..
            } = parts;
            let storage = FrameStorage::deserialize(metadata, buffers, &session.host_allocator())?;
            let validity = if children.is_empty() {
                Validity::from(dtype.nullability())
            } else if children.len() == 1 {
                let validity = children.get_async(0, &Validity::DTYPE, len).await?;
                Validity::Array(validity)
            } else {
                vortex_bail!("ZstdArray expected 0 or 1 child, got {}", children.len());
            };

            let slots = smallvec![validity_to_child(&validity, len)];
            let data = ZstdData::from_storage(storage, len);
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

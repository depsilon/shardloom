// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom to suspend ordered child reads during native deserialization.

//! [`ArrayPlugin`] implementation for [`VarBinView`].

use std::mem::size_of;
use crate::arrays::varbinview::metadata::MetadataVec;
use crate::memory::HostMemorySessionExt;
use crate::buffer::BufferHandle;

use vortex_buffer::Buffer;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure_eq;
use vortex_error::vortex_err;
use vortex_session::VortexSession;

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
use crate::arrays::VarBinView;
use crate::arrays::varbinview::BinaryView;
use crate::arrays::varbinview::VarBinViewData;
use crate::validity::Validity;

impl ArrayPlugin for VarBinView {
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
            "VarBinView plugin cannot serialize an array of another encoding",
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
                "VarBinView plugin does not recognize the serialized ID",
            );
            let ArrayDeserialization {
                dtype,
                len,
                metadata,
                buffers,
                children,
                ..
            } = parts;
            if !metadata.is_empty() {
                vortex_bail!(
                    "VarBinViewArray expects empty metadata, got {} bytes",
                    metadata.len()
                );
            }
            let Some((views_handle, data_handles)) = buffers.split_last() else {
                vortex_bail!("Expected at least 1 buffer, got 0");
            };

            let validity = if children.is_empty() {
                Validity::from(dtype.nullability())
            } else if children.len() == 1 {
                let validity = children.get_async(0, &Validity::DTYPE, len).await?;
                Validity::Array(validity)
            } else {
                vortex_bail!("Expected 0 or 1 children, got {}", children.len());
            };

            let views_nbytes = views_handle.len();
            let expected_views_nbytes = len
                .checked_mul(size_of::<BinaryView>())
                .ok_or_else(|| vortex_err!("views byte length overflow for len={len}"))?;
            if views_nbytes != expected_views_nbytes {
                vortex_bail!(
                    "Expected views buffer length {} bytes, got {} bytes",
                    expected_views_nbytes,
                    views_nbytes
                );
            }

            VarBinViewData::check_view_layout(views_handle)?;
            let allocator = session.host_allocator();

            // Device contents remain opaque; the checked constructor still validates
            // every available host view and every known payload-buffer extent.
            if buffers.iter().any(|b| b.is_on_device()) {
                let data = VarBinViewData::try_new_handle_in(
                    views_handle.clone(),
                    data_handles.iter().cloned(),
                    dtype.clone(),
                    validity.clone(),
                    &allocator,
                )?;
                let slots = VarBinViewData::make_slots(&validity, len);
                return Ok(Array::try_from_parts(ArrayParts::new(
                    self.clone(),
                    dtype.clone(),
                    len,
                    data,
                    slots,
                ))?.into_array());
            }

            // The temporary host-only validation list is independent of the final
            // handle table. It remains admitted until validation has finished.
            let data_buffers = MetadataVec::from_iter(
                data_handles.iter().map(|b| b.as_host().clone()),
                &allocator,
            )?;
            let views =
                Buffer::<BinaryView>::from_byte_buffer(views_handle.clone().as_host().clone());
            let views = VarBinViewData::validate_and_fix(
                views,
                &data_buffers,
                dtype,
                &validity,
                &mut session.create_execution_ctx(),
            )?;
            drop(data_buffers);
            // SAFETY: validate_and_fix checked all non-null values against exactly
            // these host payloads and replaced null slots with valid empty views.
            // Dropping the temporary handle list does not change the buffers.
            let data = unsafe {
                VarBinViewData::try_new_handle_in_unchecked(
                    BufferHandle::new_host(views.into_byte_buffer()),
                    data_handles.iter().cloned(),
                    dtype.clone(),
                    validity.clone(),
                    &allocator,
                )?
            };
            let slots = VarBinViewData::make_slots(&validity, len);
            Ok(Array::try_from_parts(ArrayParts::new(
                self.clone(),
                dtype.clone(),
                len,
                data,
                slots,
            ))?.into_array())
        })
    }
}

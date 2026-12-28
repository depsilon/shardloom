// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Vortex 0.97.0 recursive reference for shallow writer conformance tests.
// ShardLoom retains the upstream traversal with the same wire helpers.

use super::super::*;

pub(super) fn write_reference<'fb>(
    dtype: &DType,
    fbb: &mut FlatBufferBuilder<'fb>,
) -> VortexResult<WIPOffset<fb::DType<'fb>>> {
    Interner::default().write_recursive(fbb, dtype)
}

impl Interner {
    fn write_recursive<'fb>(
        &mut self,
        fbb: &mut FlatBufferBuilder<'fb>,
        dtype: &DType,
    ) -> VortexResult<WIPOffset<fb::DType<'fb>>> {
        let key = match dtype {
            DType::Null => DTypeKey::Null,
            DType::Bool(n) => DTypeKey::Bool(*n),
            DType::Primitive(ptype, n) => DTypeKey::Primitive(*ptype, *n),
            DType::Decimal(dt, n) => DTypeKey::Decimal(*dt, *n),
            DType::Utf8(n) => DTypeKey::Utf8(*n),
            DType::Binary(n) => DTypeKey::Binary(*n),
            DType::FixedSizeBinary(size, n) => DTypeKey::FixedSizeBinary(*size, *n),
            DType::Variant(n) => DTypeKey::Variant(*n),
            DType::List(edt, n) => DTypeKey::List(self.write_recursive(fbb, edt)?.value(), *n),
            DType::FixedSizeList(edt, size, n) => {
                DTypeKey::FixedSizeList(self.write_recursive(fbb, edt)?.value(), *size, *n)
            }
            DType::Map(map, n) => DTypeKey::Map(
                self.write_recursive(fbb, &map.key_dtype())?.value(),
                self.write_recursive(fbb, &map.value_dtype())?.value(),
                map.keys_sorted(),
                *n,
            ),
            DType::Struct(st, n) => DTypeKey::Struct(
                self.write_names(fbb, st.names()),
                self.write_recursive_fields(fbb, st.fields())?,
                *n,
            ),
            DType::Union(uv, n) => {
                // The FlatBuffers schema retains its original signed byte wire type for backwards
                // compatibility. Reinterpreting the bits preserves the full u8 tag range.
                DTypeKey::Union(
                    self.write_names(fbb, uv.names()),
                    self.write_recursive_fields(fbb, uv.variants())?,
                    self.write_bytes(fbb, uv.type_ids()),
                    *n,
                )
            }
            DType::Extension(ext) => DTypeKey::Extension(
                self.write_string(fbb, ext.id().as_ref()),
                self.write_recursive(fbb, ext.storage_dtype())?.value(),
                self.write_bytes(fbb, &ext.serialize_metadata()?),
            ),
        };

        if let Some(&offset) = self.dtypes.get(&key) {
            return Ok(WIPOffset::new(offset));
        }
        let offset = write_dtype_table(fbb, &key);
        self.dtypes.insert(key, offset.value());
        Ok(offset)
    }

    fn write_recursive_fields<'fb>(
        &mut self,
        fbb: &mut FlatBufferBuilder<'fb>,
        dtypes: impl Iterator<Item = DType>,
    ) -> VortexResult<UOffsetT> {
        let offsets = dtypes
            .map(|dtype| Ok(self.write_recursive(fbb, &dtype)?.value()))
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(self.write_offsets(fbb, offsets))
    }
}

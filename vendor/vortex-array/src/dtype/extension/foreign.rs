// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom: share the stored child and keep metadata walks bounded.

use std::fmt;
use std::fmt::Display;
use std::fmt::Formatter;
use std::hash::{Hash, Hasher};

use vortex_error::VortexResult;

use crate::dtype::DType;
use crate::dtype::extension::ExtDType;
use crate::dtype::extension::ExtDTypeRef;
use crate::dtype::extension::ExtId;
use crate::dtype::extension::ExtVTable;
use crate::scalar::ScalarValue;

/// Opaque metadata bytes and storage dtype preserved for an unregistered extension type.
#[derive(Clone)]
pub struct ForeignExtMetadata {
    pub(super) bytes: Vec<u8>,
    // Retain the actual child. Normalizing it during each outer construction
    // would duplicate an entire chain of non-nullable extensions.
    storage_dtype: DType,
}

impl ForeignExtMetadata {
    fn new(bytes: Vec<u8>, storage_dtype: &DType) -> Self {
        Self {
            bytes,
            storage_dtype: storage_dtype.clone(),
        }
    }
}

impl fmt::Debug for ForeignExtMetadata {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        // The enclosing dtype formats storage exactly once under its depth limit.
        f.debug_tuple("ForeignExtMetadata").field(&self.bytes).finish()
    }
}

impl PartialEq for ForeignExtMetadata {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
            && self.storage_dtype.as_nullable() == other.storage_dtype.as_nullable()
    }
}

impl Eq for ForeignExtMetadata {}

impl Hash for ForeignExtMetadata {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
        self.storage_dtype.as_nullable().hash(state);
    }
}

impl Display for ForeignExtMetadata {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}B", self.bytes.len())
    }
}

/// Placeholder extension dtype used when deserializing an unknown extension ID.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ForeignExtDType {
    id: ExtId,
}

impl ForeignExtDType {
    pub fn new(id: ExtId) -> Self {
        Self { id }
    }

    pub fn from_parts(
        id: ExtId,
        metadata: Vec<u8>,
        storage_dtype: DType,
    ) -> VortexResult<ExtDTypeRef> {
        // For an opaque extension the supplied child *is* the declaration.
        // Go through the checked typed constructor without reconstructing
        // the same child from a second normalized copy.
        let metadata = ForeignExtMetadata::new(metadata, &storage_dtype);
        Ok(ExtDType::try_with_vtable(Self::new(id), metadata, storage_dtype.nullability())?.erased())
    }
}

impl ExtVTable for ForeignExtDType {
    type Metadata = ForeignExtMetadata;
    type StoredMetadata = Vec<u8>;
    type NativeValue<'a> = &'a ScalarValue;

    fn id(&self) -> ExtId {
        self.id
    }

    fn serialize_metadata(&self, metadata: &Self::Metadata) -> VortexResult<Vec<u8>> {
        Ok(metadata.bytes.clone())
    }

    fn deserialize_metadata(&self, metadata: &[u8]) -> VortexResult<Self::StoredMetadata> {
        Ok(metadata.to_vec())
    }

    fn metadata_from_storage(
        &self,
        stored_metadata: Self::StoredMetadata,
        storage_dtype: &DType,
    ) -> VortexResult<Self::Metadata> {
        Ok(ForeignExtMetadata::new(stored_metadata, storage_dtype))
    }

    fn storage_dtype(metadata: &Self::Metadata) -> DType {
        metadata.storage_dtype.clone()
    }

    fn unpack_native<'a>(
        _ext_dtype: &'a ExtDType<Self>,
        storage_value: &'a ScalarValue,
    ) -> VortexResult<Self::NativeValue<'a>> {
        Ok(storage_value)
    }
}

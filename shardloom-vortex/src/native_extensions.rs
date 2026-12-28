//! One registration boundary for `ShardLoom`'s admitted logical extensions.

use vortex::array::dtype::DType;

/// The wire metadata for structured payloads omits their physical child.
/// Carry the checked child with the logical metadata in memory. Vortex
/// supplies it with a nullable root and preserves all nested nullability.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Declaration<M> {
    pub(crate) logical: M,
    pub(crate) storage: DType,
}

impl<M> std::ops::Deref for Declaration<M> {
    type Target = M;
    fn deref(&self) -> &M {
        &self.logical
    }
}

impl<M: std::fmt::Display> std::fmt::Display for Declaration<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.logical.fmt(f)
    }
}

/// Map only the physical children of a logical extension. This registry
/// has no plugins, request configuration or input buffers.
#[cfg(feature = "universal-format-io")]
pub(crate) fn physical_arrow() -> &'static vortex::arrow::ArrowSession {
    use vortex::arrow::ArrowSessionExt as _;

    static PHYSICAL: std::sync::LazyLock<vortex::arrow::ArrowSession> =
        std::sync::LazyLock::new(|| vortex::session::VortexSession::empty().arrow().clone());
    &PHYSICAL
}

pub(crate) fn register(session: &vortex::session::VortexSession) {
    crate::native_temporal::register(session);
    crate::native_uuid::register(session);
    crate::native_embedding::register(session);
    crate::native_tensor::register(session);
    crate::native_variable_tensor::register(session);
    crate::native_vector::register(session);
    crate::native_spatial::register(session);
    #[cfg(feature = "native-binary-objects")]
    crate::native_binary_type::register(session);
}

/// Logical extensions reuse the existing structural gather/empty builders.
/// Comparison admission remains a separate typed-key contract.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn payload_storage(
    dtype: &vortex::array::dtype::DType,
) -> Option<&vortex::array::dtype::DType> {
    if let Some(storage) = crate::native_uuid::storage(dtype) {
        return Some(storage);
    }
    #[cfg(feature = "native-binary-objects")]
    if let Some(storage) = crate::native_binary_type::storage(dtype) {
        return Some(storage);
    }
    structured_payload_storage(dtype)
}

/// Logical structured payloads share intake without becoming scalar keys.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn structured_payload_storage(
    dtype: &vortex::array::dtype::DType,
) -> Option<&vortex::array::dtype::DType> {
    crate::native_embedding::storage(dtype)
        .or_else(|| crate::native_tensor::storage(dtype))
        .or_else(|| crate::native_variable_tensor::storage(dtype))
        .or_else(|| crate::native_vector::storage(dtype))
        .or_else(|| crate::native_spatial::storage(dtype))
}

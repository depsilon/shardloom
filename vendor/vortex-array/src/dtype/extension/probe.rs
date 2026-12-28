// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 ShardLoom contributors

//! Test extensions can wrap any child. Keep the stored metadata's observable
//! operations separate from traversal of the extension's own storage field.

use std::fmt;
use std::hash::{Hash, Hasher};

use crate::dtype::DType;

#[derive(Clone)]
pub(crate) struct ProbeMetadata<T> {
    pub(crate) stored: T,
    pub(crate) storage: DType,
}

impl<T: fmt::Display> fmt::Display for ProbeMetadata<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.stored.fmt(f)
    }
}

impl<T: fmt::Debug> fmt::Debug for ProbeMetadata<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.stored.fmt(f)
    }
}

impl<T: PartialEq> PartialEq for ProbeMetadata<T> {
    fn eq(&self, other: &Self) -> bool {
        self.stored == other.stored
    }
}

impl<T: Eq> Eq for ProbeMetadata<T> {}

impl<T: Hash> Hash for ProbeMetadata<T> {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        self.stored.hash(hasher)
    }
}

//! A logical file occurrence may arrive by path or with a checked-out
//! resident view. Resolve that distinction before reading the footer or data.

use crate::resident_session::NativeExecutionContext;
use shardloom_core::DatasetUri;
use std::{borrow::Cow, path::Path};
use vortex::{file::VortexFile, io::runtime::BlockingRuntime, session::VortexSession};

pub(super) enum Input<'a> {
    Path(&'a DatasetUri, &'a Path),
    #[cfg(unix)]
    Held(
        &'a DatasetUri,
        crate::resident_session::PartitionFileView<'a>,
    ),
}

pub(super) struct Source<'a> {
    pub(super) uri: &'a DatasetUri,
    pub(super) path: &'a Path,
    pub(super) file: Cow<'a, VortexFile>,
    pub(super) payload_partition: Option<usize>,
}

#[cfg(unix)]
impl<'a> Source<'a> {
    pub(super) fn held(
        uri: &'a DatasetUri,
        view: crate::resident_session::PartitionFileView<'a>,
    ) -> Self {
        Self {
            uri,
            path: view.path,
            file: Cow::Borrowed(view.file),
            payload_partition: Some(view.first),
        }
    }
}

impl<'a> Input<'a> {
    pub(super) fn open(
        self,
        session: &VortexSession,
        runtime: &impl BlockingRuntime,
        context: Option<&NativeExecutionContext<'_>>,
    ) -> vortex::error::VortexResult<Source<'a>> {
        match self {
            Self::Path(uri, path) => Ok(Source {
                uri,
                path,
                file: Cow::Owned(
                    runtime.block_on(super::open_local_vortex_file(session, path, context))?,
                ),
                payload_partition: None,
            }),
            #[cfg(unix)]
            Self::Held(uri, view) => Ok(Source::held(uri, view)),
        }
    }
}

impl<'a> From<&'a super::LocalVortexPartitionSource> for Input<'a> {
    fn from(source: &'a super::LocalVortexPartitionSource) -> Self {
        Self::Path(&source.uri, &source.path)
    }
}

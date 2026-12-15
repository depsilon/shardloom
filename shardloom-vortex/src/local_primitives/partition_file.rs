//! A logical file occurrence may arrive by path or with a checked-out
//! resident view. Resolve that distinction before reading the footer or data.

use super::{Result, ShardLoomError};
use crate::{resident_session::NativeExecutionContext, source_identity::SourceIdentity};
use shardloom_core::DatasetUri;
use std::{borrow::Cow, path::Path, sync::Arc};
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

/// Resolve only the next requested input. A repeated path can share a
/// checked file within a consecutive run. Release the extra view before
/// switching paths so streaming scans never retain the whole input list.
/// Each occurrence still contributes its own rows and ordering coordinates.
pub(super) fn opened<'a>(
    inputs: impl Iterator<Item = Input<'a>>,
    session: &VortexSession,
    runtime: &impl BlockingRuntime,
    context: Option<&NativeExecutionContext<'_>>,
    on_error: impl Fn(usize, vortex::error::VortexError) -> ShardLoomError,
) -> impl Iterator<Item = Result<Source<'a>>> {
    let mut inputs = inputs.enumerate().peekable();
    let mut next: Option<(usize, VortexFile, Arc<SourceIdentity>)> = None;
    std::iter::from_fn(move || {
        let (index, input) = inputs.next()?;
        Some(super::check_local_vortex_context(context).and_then(|()| {
            let (uri, path) = match input {
                Input::Path(uri, path) => (uri, path),
                #[cfg(unix)]
                Input::Held(uri, view) => return Ok(Source::held(uri, view)),
            };
            let (file, payload_partition) = if let Some(context) = context {
                let (first, file, identity) = if let Some(shared) = next.take() {
                    shared.2.validate()?;
                    shared
                } else {
                    let (file, identity) = runtime
                        .block_on(context.open_local_file_with_identity(path))
                        .map_err(|error| on_error(index, error))?;
                    (index, file, identity)
                };
                if matches!(inputs.peek(), Some((_, Input::Path(_, following)))
                    if path.as_os_str() == following.as_os_str())
                {
                    next = Some((first, file.clone(), identity));
                }
                (file, Some(first))
            } else {
                let file = runtime
                    .block_on(super::open_local_vortex_file(session, path, None))
                    .map_err(|error| on_error(index, error))?;
                (file, None)
            };
            Ok(Source {
                uri,
                path,
                file: Cow::Owned(file),
                payload_partition,
            })
        }))
    })
}

impl<'a> From<&'a super::LocalVortexPartitionSource> for Input<'a> {
    fn from(source: &'a super::LocalVortexPartitionSource) -> Self {
        Self::Path(&source.uri, &source.path)
    }
}

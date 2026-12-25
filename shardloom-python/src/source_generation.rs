//! A detached set of local source names. The caller supplies the session
//! for every capture, so checking after reopen needs no previous context.

use super::{
    native_error,
    resources::NativeResources,
    session::{NativeSession, SessionOwner},
};
use pyo3::prelude::*;
use shardloom_runtime::native::LocalSourceSet;
use std::path::PathBuf;
use std::sync::Weak;

#[pyclass(name = "LocalSources", module = "shardloom._native", frozen)]
pub(super) struct NativeLocalSources(pub(super) LocalSourceSet, pub(super) Weak<SessionOwner>);

fn encode(digest: [u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut result = String::with_capacity(64);
    for byte in digest {
        write!(result, "{byte:02x}").expect("hex into a string");
    }
    result
}

#[pymethods]
impl NativeLocalSources {
    #[getter]
    fn paths(&self) -> Vec<PathBuf> {
        self.0.paths().map(std::path::Path::to_path_buf).collect()
    }

    /// The session is part of the grant. Never transfer authority across jobs.
    #[allow(clippy::needless_pass_by_value)] // PyO3 extracts an owned sequence of borrowed handles.
    fn covered_by(&self, allowed: Vec<PyRef<'_, Self>>) -> bool {
        self.0.covered_by(
            &allowed
                .iter()
                .filter(|candidate| Weak::ptr_eq(&candidate.1, &self.1))
                .map(|candidate| &candidate.0),
        )
    }

    #[pyo3(signature = (session, *, destination=None, resources=None, timeout=None))]
    #[allow(clippy::needless_pass_by_value)] // PyO3 extracts an owned path for the detached native call.
    fn capture(
        &self,
        py: Python<'_>,
        session: &NativeSession,
        destination: Option<PathBuf>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(String, bool)> {
        let owner = &session.owner;
        let token = owner.begin_operation(timeout)?;
        let resources = owner.resources(resources).map_err(native_error)?;
        let (digest, collection) = py
            .detach(|| {
                super::failure::with_resources(
                    &owner.runtime,
                    resources,
                    &token,
                    |session, _, _| self.0.capture(session, &token, destination.as_deref()),
                )
            })
            .map_err(|failure| failure.into_python(native_error))?;
        Ok((encode(digest), collection))
    }

    /// Safe between batches delivered by the original owner. A fresh
    /// operation here could wait forever for the consumer making this call.
    #[pyo3(signature=(*,timeout=None))]
    fn current_generation(
        &self,
        py: Python<'_>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<String> {
        let owner = self
            .1
            .upgrade()
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("source context is closed"))?;
        let token = owner.begin_operation(timeout)?;
        py.detach(|| self.0.current_generation(&token))
            .map(encode)
            .map_err(native_error)
    }
}

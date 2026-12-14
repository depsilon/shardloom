//! SQL text owns its inert declaration for one request. Source generations,
//! schemas, budgets, data and execution results are never cached here.

use std::{
    ops::Deref,
    sync::{Arc, OnceLock},
};

use shardloom_plan::sql_binder::SqlRoutingSyntax;

#[cfg(all(feature = "vortex-local-primitives", unix))]
use super::{ShardLoomError, native::NativeRelationDeclaration};

struct Binding {
    syntax: SqlRoutingSyntax,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    declaration: Result<NativeRelationDeclaration, ShardLoomError>,
}

#[derive(Clone)]
pub(super) struct WorkflowSql {
    text: Arc<str>,
    binding: Arc<OnceLock<Binding>>,
}

impl From<&str> for WorkflowSql {
    fn from(text: &str) -> Self {
        Self {
            text: text.into(),
            binding: Arc::default(),
        }
    }
}

impl From<String> for WorkflowSql {
    fn from(text: String) -> Self {
        Self::from(text.as_str())
    }
}

impl std::fmt::Debug for WorkflowSql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.text.fmt(f)
    }
}

impl Deref for WorkflowSql {
    type Target = str;

    fn deref(&self) -> &str {
        &self.text
    }
}

impl PartialEq for WorkflowSql {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl Eq for WorkflowSql {}

impl WorkflowSql {
    fn binding(&self) -> &Binding {
        self.bind(None)
    }

    fn bind(
        &self,
        #[cfg_attr(
            not(all(feature = "vortex-local-primitives", unix)),
            allow(unused_variables)
        )]
        request: Option<&super::PublicWorkflowRouteRequest>,
    ) -> &Binding {
        self.binding.get_or_init(|| {
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            {
                let mut syntax = SqlRoutingSyntax::default();
                let declaration = NativeRelationDeclaration::routed_sql(self, &mut syntax, request);
                Binding {
                    syntax,
                    declaration,
                }
            }
            #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
            {
                Binding {
                    syntax: SqlRoutingSyntax::inspect(self),
                }
            }
        })
    }

    pub(super) fn syntax(&self) -> &SqlRoutingSyntax {
        &self.binding().syntax
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl WorkflowSql {
    pub(super) fn bind_request(&self, request: &super::PublicWorkflowRouteRequest) {
        self.bind(Some(request));
    }

    pub(super) fn declaration(&self) -> Result<&NativeRelationDeclaration, ShardLoomError> {
        self.binding().declaration.as_ref().map_err(Clone::clone)
    }

    /// A prepared operation needs only the identity of the original request.
    /// Release its parser tree when the request finishes.
    pub(super) fn identity(&self) -> Self {
        Self {
            text: self.text.clone(),
            binding: Arc::default(),
        }
    }

    pub(super) fn source_count(&self) -> Result<usize, ShardLoomError> {
        Ok(self.declaration()?.source_count())
    }
}

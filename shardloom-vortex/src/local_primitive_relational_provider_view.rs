//! Borrow equivalent nested nodes and flat stages without rebuilding a tree.

use crate::local_primitives::{
    LocalVortexScanPlan, native_relational_aggregate,
    native_relational_expression::Expression,
    native_relational_sort,
    prepared_relational::{Node, NodeKind, PipelineKind, PipelineStage, ScanSource, SetKind},
};
use shardloom_core::{DatasetUri, PredicateExpr};
use vortex::array::dtype::DType;

#[derive(Clone, Copy)]
pub(super) enum View<'a> {
    Node(&'a Node),
    Stages {
        input: &'a Node,
        stages: &'a [PipelineStage],
    },
}

/// All partition members must be validated before the declaration can be
/// replaced. The first scan supplies names to the existing semantic lowering.
pub(super) struct Target<'a> {
    pub(super) index: usize,
    pub(super) partitions: Option<&'a Node>,
    scan: &'a LocalVortexScanPlan,
    predicate: &'a Option<PredicateExpr>,
}

impl<'a> Target<'a> {
    /// A retained scan is valid only for the same predicate and ordered
    /// physical fields. Aliases and the result prefix are applied separately.
    pub(super) fn projection(
        &self,
        request: &super::Request,
        dtype: &DType,
    ) -> super::Result<Option<std::borrow::Cow<'a, LocalVortexScanPlan>>> {
        use shardloom_plan::ProjectionRequest;
        use std::borrow::Cow;
        if !matches!(
            request.kind,
            super::Kind::ProjectColumns | super::Kind::FilterAndProject
        ) {
            return Ok(None);
        }
        if self.predicate == &request.predicate
            && let ProjectionRequest::Columns(columns) = &request.projection
            && columns
                .iter()
                .map(shardloom_core::ColumnRef::as_str)
                .eq(self.scan.projected_columns.iter().map(String::as_str))
        {
            return Ok(Some(Cow::Borrowed(self.scan)));
        }
        // A reordered or newly combined projection must be checked against
        // this source. Admission and execution consume this one new plan.
        Ok(Some(Cow::Owned(super::native::row_export_scan_plan(
            request, dtype,
        )?)))
    }
}

pub(super) enum Kind<'a> {
    UnionAll {
        node: &'a Node,
        left: View<'a>,
    },
    Scan {
        source: &'a ScanSource,
        source_uri: &'a DatasetUri,
        predicate: &'a Option<PredicateExpr>,
        plan: &'a LocalVortexScanPlan,
    },
    Project {
        input: View<'a>,
        expressions: &'a [Expression],
    },
    Filter {
        input: View<'a>,
        predicate: &'a Expression,
    },
    Aggregate {
        input: View<'a>,
        spec: &'a native_relational_aggregate::Spec,
        count_partial: bool,
    },
    Sort {
        input: View<'a>,
        spec: &'a native_relational_sort::Spec,
    },
    Limit {
        input: View<'a>,
        offset: usize,
        count: usize,
    },
    Unsupported,
}

impl<'a> View<'a> {
    fn normalized(mut self) -> Self {
        loop {
            self = match self {
                Self::Node(Node {
                    kind: NodeKind::Pipeline { input, stages },
                    ..
                }) => Self::Stages { input, stages },
                Self::Stages { input, stages: [] } => Self::Node(input),
                _ => return self,
            };
        }
    }

    pub(super) fn fields(self) -> &'a [(String, DType)] {
        match self.normalized() {
            Self::Node(node) => &node.fields,
            Self::Stages { stages, .. } => &stages.last().expect("nonempty stages").fields,
        }
    }

    pub(super) fn kind(self) -> Kind<'a> {
        match self.normalized() {
            Self::Node(node) => match &node.kind {
                NodeKind::Set {
                    left,
                    kind: SetKind::UnionAll,
                    ..
                } => Kind::UnionAll {
                    node,
                    left: Self::Node(left),
                },
                NodeKind::Scan {
                    source,
                    source_uri,
                    predicate,
                    plan,
                    ..
                } => Kind::Scan {
                    source,
                    source_uri,
                    predicate,
                    plan,
                },
                NodeKind::Project { input, expressions } => Kind::Project {
                    input: Self::Node(input),
                    expressions,
                },
                NodeKind::Filter { input, predicate } => Kind::Filter {
                    input: Self::Node(input),
                    predicate,
                },
                NodeKind::Aggregate {
                    input,
                    spec,
                    expansion: None,
                    count_partial,
                    ..
                } => match spec.plain_measures() {
                    Some(spec) => Kind::Aggregate {
                        input: Self::Node(input),
                        spec,
                        count_partial: *count_partial,
                    },
                    None => Kind::Unsupported,
                },
                NodeKind::Sort { input, spec, .. } => Kind::Sort {
                    input: Self::Node(input),
                    spec,
                },
                NodeKind::Limit {
                    input,
                    offset,
                    count,
                } => Kind::Limit {
                    input: Self::Node(input),
                    offset: *offset,
                    count: *count,
                },
                _ => Kind::Unsupported,
            },
            Self::Stages { input, stages } => {
                let (stage, stages) = stages.split_last().expect("nonempty stages");
                let input = Self::Stages { input, stages };
                match &stage.kind {
                    PipelineKind::Project(expressions) => Kind::Project { input, expressions },
                    PipelineKind::Filter(predicate) => Kind::Filter { input, predicate },
                    PipelineKind::Limit { offset, count } => Kind::Limit {
                        input,
                        offset: *offset,
                        count: *count,
                    },
                    PipelineKind::Observe(_) | PipelineKind::ApplicationBatch(_) => {
                        Kind::Unsupported
                    }
                }
            }
        }
    }

    pub(super) fn target(mut self) -> Option<Target<'a>> {
        let mut reduction = false;
        let mut partitions = None;
        loop {
            self = match self.kind() {
                Kind::Scan {
                    source: ScanSource::File(index),
                    predicate,
                    plan,
                    ..
                } => {
                    return Some(Target {
                        index: *index,
                        partitions,
                        scan: plan,
                        predicate,
                    });
                }
                Kind::UnionAll { node, left } if reduction => {
                    partitions.get_or_insert(node);
                    left
                }
                _ if partitions.is_some() => return None,
                Kind::Aggregate { input, .. } | Kind::Sort { input, .. } => {
                    reduction = true;
                    input
                }
                Kind::Project { input, .. }
                | Kind::Filter { input, .. }
                | Kind::Limit { input, .. } => input,
                _ => return None,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_primitives::{VortexQueryPrimitiveRequest as Request, row_export_scan_plan};
    use shardloom_core::{ColumnRef, ComparisonOp, StatValue};
    use shardloom_plan::ProjectionRequest;
    use std::borrow::Cow;
    use vortex::array::dtype::{Nullability, PType};

    #[test]
    fn projection_reuse_requires_the_same_fields_in_order_and_the_same_predicate() {
        let fields = |names: &[&str]| {
            ProjectionRequest::columns(
                names
                    .iter()
                    .map(|name| ColumnRef::new(*name).unwrap())
                    .collect(),
            )
        };
        let dtype = DType::struct_(
            ["a", "b"]
                .into_iter()
                .map(|name| (name, DType::Primitive(PType::I64, Nullability::NonNullable))),
            Nullability::NonNullable,
        );
        let mut request = Request::filter_and_project(
            DatasetUri::new("file.vortex").unwrap(),
            PredicateExpr::Compare {
                column: ColumnRef::new("a").unwrap(),
                op: ComparisonOp::Gt,
                value: StatValue::Int64(3),
            },
            fields(&["a", "b"]),
        );
        let scan = row_export_scan_plan(&request, &dtype).unwrap();
        let predicate = request.predicate.clone();
        let target = Target {
            index: 0,
            partitions: None,
            scan: &scan,
            predicate: &predicate,
        };
        request.source_order_limit = Some(1);
        assert!(
            matches!(target.projection(&request, &dtype).unwrap(), Some(Cow::Borrowed(found)) if std::ptr::eq(found, &raw const scan))
        );
        request.projection = fields(&["b", "a"]);
        let Some(Cow::Owned(reordered)) = target.projection(&request, &dtype).unwrap() else {
            panic!("projection order changed")
        };
        assert_eq!(reordered.projected_columns, ["b", "a"]);
        request.projection = fields(&["a", "b"]);
        request.predicate = Some(PredicateExpr::AlwaysFalse);
        let Some(Cow::Owned(filtered)) = target.projection(&request, &dtype).unwrap() else {
            panic!("predicate changed")
        };
        assert_eq!(
            filtered.pushdown_predicate,
            Some(PredicateExpr::AlwaysFalse)
        );
        request.projection = fields(&["absent"]);
        assert!(target.projection(&request, &dtype).is_err());
    }
}

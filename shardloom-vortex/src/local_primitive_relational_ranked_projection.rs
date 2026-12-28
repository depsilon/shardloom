//! Resolve ordering dependencies through the ordinary row-local source path.
//! Only untouched output fields may wait for a winning position. Every
//! computed expression must execute on its original domain before Top-K.

use super::super::{
    Node, NodeKind, ScanSource,
    native_relational_expression::{Expression, Kind},
    native_relational_sort::Spec,
    source_path::{self, Step},
    transform,
};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::{
    ArrayRef, FieldNames, NativeExecutionContext, StructArray, Validity, column, vortex_error,
};
use super::{Result, failed};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use vortex::array::IntoArray as _;

/// The aggregate read counters include subplans. Only attribute deferral to
/// the returned ordering if it is the sole producer beneath limits and direct
/// output aliases, and its input contains no other ordering or side relation.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(in super::super) fn orders_output(mut root: &Node) -> bool {
    use super::super::PipelineKind;
    loop {
        root = match &root.kind {
            NodeKind::Project { input, expressions }
                if transform::column_projection(expressions) =>
            {
                input
            }
            NodeKind::Limit { input, .. } => input,
            NodeKind::Pipeline { input, stages }
                if stages.iter().all(|stage| match &stage.kind {
                    PipelineKind::Project(expressions) => transform::column_projection(expressions),
                    PipelineKind::Limit { .. } => true,
                    _ => false,
                }) =>
            {
                input
            }
            NodeKind::Sort {
                input,
                output_prefix: Some(_),
                ..
            } => {
                return Path::inspect(input).is_some_and(|path| {
                    matches!(
                        path.scan,
                        NodeKind::Scan {
                            source: ScanSource::Batch { .. },
                            ..
                        }
                    )
                });
            }
            _ => return false,
        };
    }
}

pub(super) struct Path<'a> {
    pub(super) scan: &'a NodeKind,
    pub(super) computed: bool,
}

impl<'a> Path<'a> {
    /// Keep the all-direct path allocation free through structural admission.
    pub(super) fn inspect(input: &'a Node) -> Option<Self> {
        let mut computed = false;
        let scan = source_path::walk(&input.kind, &input.fields, |step| {
            match step {
                Step::ProjectionKernel(_) => {}
                Step::Filter(..) => computed = true,
                Step::Project(_, expressions) => {
                    computed |= !transform::column_projection(expressions);
                }
            }
            Some(())
        })?;
        matches!(
            scan.kind,
            NodeKind::Scan {
                source: ScanSource::Batch { .. } | ScanSource::File(_),
                ..
            }
        )
        .then_some(Self {
            scan: scan.kind,
            computed,
        })
    }
}

pub(super) fn physical<'a>(input: &'a Node, name: &'a str) -> Option<&'a str> {
    let (source, column) = source_path::physical_column(input, name)?;
    source
        .fields
        .iter()
        .any(|(field, _)| field == column)
        .then_some(column)
}

enum Action<'a> {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Filter(&'a Expression),
    Project(Vec<(&'a str, &'a Expression)>),
}

pub(super) struct Program<'a> {
    // None is a computed key retained by the prefix. A direct key can
    // also be returned under multiple aliases, including non-key outputs.
    pub(super) mapping: Vec<Option<&'a str>>,
    actions: Vec<Action<'a>>,
}

fn include<'a>(names: &mut Vec<&'a str>, name: &'a str) {
    if !names.contains(&name) {
        names.push(name);
    }
}

fn dependencies<'a>(expression: &'a Expression, names: &mut Vec<&'a str>) -> Result<()> {
    expression.visit_columns(&mut |name| {
        include(names, name);
        Ok(())
    })
}

impl<'a> Program<'a> {
    pub(super) fn bind(
        input: &'a Node,
        spec: &'a Spec,
        computed: bool,
        columns: &mut Vec<String>,
    ) -> Result<Option<Self>> {
        let mut program = Self {
            mapping: Vec::with_capacity(spec.fields.len()),
            actions: Vec::new(),
        };
        let mut needed = Vec::with_capacity(spec.names.len());
        for (name, _) in &spec.fields {
            let field = physical(input, name);
            if spec.names.contains(name) {
                let key = if computed {
                    name.as_str()
                } else {
                    field.ok_or_else(|| failed("ranked direct key is absent"))?
                };
                include(&mut needed, key);
            } else if field.is_none() {
                // Never defer a fallible expression to the winning rows.
                return Ok(None);
            }
            program.mapping.push(field);
        }
        if computed {
            let mut steps = Vec::new();
            source_path::walk(&input.kind, &input.fields, |step| {
                steps.push(step);
                Some(())
            })
            .ok_or_else(|| failed("ranked source path changed after admission"))?;
            for step in steps {
                match step {
                    Step::ProjectionKernel(_) => return Ok(None),
                    #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
                    Step::Filter(..) => return Ok(None),
                    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                    Step::Filter(_, predicate) => {
                        dependencies(predicate, &mut needed)?;
                        program.actions.push(Action::Filter(predicate));
                    }
                    Step::Project(fields, expressions) => {
                        let mut project = Vec::with_capacity(needed.len());
                        let mut upstream = Vec::new();
                        for ((name, _), expression) in fields.iter().zip(expressions.iter()) {
                            if needed.contains(&name.as_str()) {
                                dependencies(expression, &mut upstream)?;
                                project.push((name.as_str(), expression));
                            } else if !matches!(&expression.kind, Kind::Column(_)) {
                                // Hidden computed outputs still have to be evaluated.
                                return Ok(None);
                            }
                        }
                        if project.len() != needed.len() {
                            return Ok(None);
                        }
                        program.actions.push(Action::Project(project));
                        needed = upstream;
                    }
                }
            }
        }
        columns.extend(needed.into_iter().map(str::to_owned));
        Ok(Some(program))
    }

    pub(super) fn computed(&self) -> bool {
        !self.actions.is_empty()
    }

    pub(super) fn has_name(&self, name: &str) -> bool {
        self.actions.iter().any(|action| {
            matches!(action, Action::Project(fields) if fields.iter().any(|(field, _)| *field == name))
        })
    }

    pub(super) fn physical_at(&self, index: usize) -> Result<&str> {
        self.mapping
            .get(index)
            .copied()
            .flatten()
            .ok_or_else(|| failed("ranked payload mapping is absent"))
    }

    /// Apply the borrowed bound expressions in producer order. Row selection
    /// also selects the private source positions. Reuse indices refer to the
    /// unpruned projection, so a shortened projection uses ordinary evaluation.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn apply(
        &self,
        mut input: ArrayRef,
        position: &str,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        for action in self.actions.iter().rev() {
            if input.is_empty() {
                return Ok(None);
            }
            input = match action {
                Action::Filter(predicate) => {
                    let rows = predicate.filter_rows(&input, context)?;
                    if rows.is_empty() {
                        return Ok(None);
                    }
                    rows.select(&input, context)?
                }
                Action::Project(fields) => {
                    let mut arrays = Vec::with_capacity(fields.len() + 1);
                    for (_, expression) in fields {
                        arrays.push(expression.evaluate(&input, context)?);
                    }
                    arrays.push(column(&input, position)?);
                    let names = fields
                        .iter()
                        .map(|(name, _)| *name)
                        .chain(std::iter::once(position))
                        .collect::<FieldNames>();
                    StructArray::try_new(names, arrays, input.len(), Validity::NonNullable)
                        .map_err(vortex_error)?
                        .into_array()
                }
            };
        }
        Ok(Some(input))
    }
}

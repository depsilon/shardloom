//! Lend positions only after the ordinary join scheduler has sealed every
//! restriction and build. The aggregate gets its keys from the match frame
//! and evaluates its original measures on a narrow native projection.

use super::super::super::BoundExpressions;
use super::super::{
    AggregateSpec, DType, ExpressionKind, Function, Measures, NativeExecutionContext,
    NativeJoinAggregateWork, Node, NodeKind, Nullability, Origin, PipelineKind, Program,
    ReservedVec, Result, Source, bind, failed, measure_bind::Inputs, position, position_dtype,
    record_work,
};
use super::{Execution, Reduction};
use crate::local_primitives::{
    native_relational_aggregate::Aggregate, native_relational_expression,
    native_relational_matches::BoundKeys, native_relational_rows::Rows, vortex_error,
};
use crate::relational_query::VortexRelationalJoinKind as Kind;
use vortex::array::{
    ArrayRef, IntoArray, arrays::StructArray, dtype::FieldNames, validity::Validity,
};

/// The group slot describes input coordinates. The projection index
/// describes when the bound function must run.
#[derive(Clone, Copy)]
struct DateGroup {
    slot: usize,
    projection: usize,
}

pub(in super::super) struct Page {
    date_group: Option<DateGroup>,
    columns: ReservedVec<(Origin, String)>,
    outputs: ReservedVec<(usize, String)>,
    expressions: Option<BoundExpressions>,
}

fn decimal(dtype: &DType) -> bool {
    matches!(dtype, DType::Decimal(d, _) if crate::native_payload_schema::admitted_decimal(*d))
}

fn projection(node: &Node) -> (&Node, Option<&BoundExpressions>) {
    match &node.kind {
        NodeKind::Project { input, expressions } => (input, Some(expressions)),
        NodeKind::Pipeline { input, stages } if stages.len() == 1 => match &stages[0].kind {
            PipelineKind::Project(expressions) => (input, Some(expressions)),
            _ => (node, None),
        },
        _ => (node, None),
    }
}

fn supports_measures(spec: &AggregateSpec) -> bool {
    !spec.group_names.is_empty()
        && spec.measures.iter().any(|m| m.decimal_source.is_some())
        && spec.measures.iter().all(|m| {
            (matches!(m.function, Function::Sum | Function::Avg) && m.decimal_source.is_some()
                || m.function == Function::Count)
                && m.filter_column.is_none()
                && m.secondary_column.is_none()
                && m.selection.is_none()
                && m.distinct_fields.is_empty()
        })
}

macro_rules! decision {
    ($context:expr, $event:ident) => {
        #[cfg(feature = "native-plan-observation")]
        $context.observe_physical(|work| {
            let count = &mut work.projected.$event;
            *count = count.saturating_add(1);
        })?;
    };
}

impl Execution {
    fn accepts_stages(
        &self,
        stages: &[super::Stage<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        for (index, (stage, active)) in stages.iter().zip(&self.stages.values).enumerate() {
            context.check_cancelled()?;
            // A sealed membership stage emits only a probe coordinate.
            // Its witness must never appear as a group key or measure.
            if !matches!(
                stage.spec.kind,
                Kind::Inner | Kind::LeftSemi | Kind::LeftAnti
            ) || stage.spec.condition.is_some()
            {
                decision!(context, shape);
                return Ok(false);
            }
            if !active.join.supplies_positions() {
                decision!(context, restricted);
                return Ok(false);
            }
            if index != 0
                && !active.join.accepts_parent(
                    &stages[index - 1].validation.values,
                    &stage.validation.values,
                )
            {
                decision!(context, covered);
                return Ok(false);
            }
        }

        Ok(true)
    }

    pub(in super::super::super) fn bind_projected(
        &mut self,
        node: &Node,
        expected: &Node,
        program: &Program,
        filters: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.count_partial || self.stages.values.len() < 2 {
            return Ok(());
        }
        decision!(context, considered);
        let Some(spec) = program
            .plain_measures()
            .filter(|spec| supports_measures(spec))
        else {
            decision!(context, measure);
            return Ok(());
        };
        let (source, expressions) = projection(node);
        if !matches!(source.kind, NodeKind::Join { .. }) {
            decision!(context, source);
            return Ok(());
        }
        let mut stages = ReservedVec::new(context.memory())?;
        let Some((fact, origins)) = bind(source, &mut stages, true, context)? else {
            decision!(context, origins);
            return Ok(());
        };
        // Combined witnesses and post-join predicates keep their original
        // owner. A frame must correspond to exactly one scheduled join.
        if !std::ptr::eq(fact, expected) || stages.values.len() != self.stages.values.len() {
            decision!(context, frames);
            return Ok(());
        }
        if !self.accepts_stages(&stages.values, context)? {
            return Ok(());
        }

        let Some((page, Inputs { groups, measures })) =
            Page::bind(node, source, expressions, &origins.values, spec, context)?
        else {
            decision!(context, projection);
            return Ok(());
        };
        let Some(mut dimensions) =
            ReservedVec::try_with_capacity(context.memory(), stages.values.len())?
        else {
            decision!(context, credit);
            return Ok(());
        };
        for (index, (stage, active)) in stages.values.iter().zip(&self.stages.values).enumerate() {
            let fields = if stage.spec.needs_build_columns() {
                stage.right.fields.as_slice()
            } else {
                &[]
            };
            let source = index + 1;
            let required = &measures.required.values;
            let selected = |column| required.contains(&Origin { source, column });
            let Some(mut owner) = Source::try_build(fields, &active.join, context, selected)?
            else {
                decision!(context, build);
                return Ok(());
            };
            // Only carried keys need another observation after this join.
            // A deferred final key can still be taken once in match order.
            if source < stages.values.len() {
                let rows = active.join.right_table().rows();
                if !carry_groups(&groups.values, required, source, &mut owner, rows, context)? {
                    decision!(context, carry);
                    return Ok(());
                }
            }
            dimensions.values.push(owner);
        }
        for (stage, active) in stages.values.into_iter().zip(&mut self.stages.values) {
            active.keys = stage.probe;
            active.validation = stage.validation;
        }
        decision!(context, admitted);
        self.position_plan = true;
        self.reduction = Some(Reduction {
            products: None,
            dimensions,
            groups,
            measures,
            page: Some(page),
            dtype: DType::struct_(node.fields.clone(), Nullability::NonNullable),
        });
        record_work(
            context,
            NativeJoinAggregateWork {
                chains_considered: 1,
                probe_filters_pushed: u64::try_from(filters).unwrap_or(u64::MAX),
                ..Default::default()
            },
        )
    }
}

/// A key observed through more than one match frame needs an immutable
/// domain. A measure must keep its selected coordinates for page evaluation.
pub(super) fn carry_groups(
    groups: &[Origin],
    measures: &[Origin],
    source: usize,
    owner: &mut Source,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    for group in groups.iter().filter(|group| group.source == source) {
        if measures.contains(group) {
            return Ok(false);
        }
        if source != 0 && owner.select_build_group(group.column, rows, context)? {
            continue;
        }
        if !owner.carry_key(group.column, rows, context)? {
            #[cfg(feature = "native-plan-observation")]
            if source == 0 {
                owner.observe_group_decline(group.column, context)?;
            }
            return Ok(false);
        }
    }
    Ok(true)
}

impl Page {
    fn bind(
        node: &Node,
        source: &Node,
        expressions: Option<&BoundExpressions>,
        origins: &[Origin],
        spec: &AggregateSpec,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(Self, Inputs)>> {
        if expressions.is_some_and(|exprs| exprs.len() != node.fields.len())
            || spec
                .measures
                .iter()
                .filter_map(|m| m.column.as_deref())
                .any(|name| position(node, name).is_none())
        {
            return Ok(None);
        }
        let mut groups = ReservedVec::with_capacity(context.memory(), spec.group_names.len())?;
        let mut date_group = None;
        for (slot, name) in spec.group_names.iter().enumerate() {
            let Some(index) = position(node, name) else {
                return Ok(None);
            };
            let dtype = &node.fields[index].1;
            let (column, input_type): (&str, &DType) = match expressions.map(|exprs| &exprs[index])
            {
                None => (name, dtype),
                Some(expr) => match &expr.kind {
                    ExpressionKind::Column(column) => (column, dtype),
                    _ if slot < 2 && date_group.is_none() && &expr.dtype == dtype => {
                        let Some(operand) = expr.matched_date_operand() else {
                            return Ok(None);
                        };
                        date_group = Some(DateGroup {
                            slot,
                            projection: index,
                        });
                        operand
                    }
                    _ => return Ok(None),
                },
            };
            let Some(pos) = position(source, column) else {
                return Ok(None);
            };
            if *input_type != source.fields[pos].1
                || !(position_dtype(input_type)
                    || decimal(input_type)
                    || crate::native_temporal::accepts_all_storage_values(input_type))
            {
                return Ok(None);
            }
            groups.values.push(origins[pos]);
        }
        let mut measures = Measures::new(context)?;
        let mut page = Page {
            date_group,
            columns: ReservedVec::new(context.memory())?,
            outputs: ReservedVec::new(context.memory())?,
            expressions: expressions.cloned(),
        };
        for (i, (name, dtype)) in node.fields.iter().enumerate() {
            let used = spec
                .measures
                .iter()
                .any(|m| m.column.as_ref() == Some(name));
            if let Some(exprs) = expressions {
                let expr = &exprs[i];
                if !used && matches!(expr.kind, ExpressionKind::Column(_)) {
                    continue;
                }
                if date_group.is_some_and(|key| key.projection == i) {
                    page.outputs.push((i, name.clone()))?;
                    continue;
                }
                // An omitted grouping column cannot supply a completed
                // array. Preserve the expression's original output index.
                if !decimal(dtype)
                    || expr.any_reuse(&|index| {
                        page.outputs
                            .values
                            .binary_search_by_key(&index, |(at, _)| *at)
                            .is_err()
                    })
                {
                    return Ok(None);
                }
                let mut supported = true;
                expr.visit_columns(&mut |field| {
                    supported &= page.add(source, origins, field)?;
                    Ok(())
                })?;
                if !supported {
                    return Ok(None);
                }
                page.outputs.push((i, name.clone()))?;
            } else if used && !page.add(source, origins, name)? {
                return Ok(None);
            }
        }
        if page.columns.values.is_empty() {
            return Ok(None);
        }
        for (origin, _) in &page.columns.values {
            measures.required.push(*origin)?;
        }
        Ok(Some((page, Inputs { groups, measures })))
    }

    fn add(&mut self, source: &Node, origins: &[Origin], name: &str) -> Result<bool> {
        let Some(index) = position(source, name) else {
            return Ok(false);
        };
        if !decimal(&source.fields[index].1) {
            return Ok(false);
        }
        if !self.columns.values.iter().any(|(_, field)| field == name) {
            self.columns.push((origins[index], name.to_owned()))?;
        }
        Ok(true)
    }

    pub(super) fn consume(
        &self,
        keys: &BoundKeys<'_>,
        aggregate: &mut Aggregate<'_>,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let mut columns = ReservedVec::with_capacity(context.memory(), self.columns.values.len())?;
        for (origin, _) in &self.columns.values {
            columns.values.push(keys.matched_decimal(*origin)?);
        }
        let input = assemble(&self.columns.values, columns, keys.len())?;
        let Some(expressions) = &self.expressions else {
            return aggregate.consume_projected_matches(keys, &input, dtype, context, batch_rows);
        };
        let mut outputs = ReservedVec::with_capacity(context.memory(), self.outputs.values.len())?;
        let mut projected = None;
        for (i, _) in &self.outputs.values {
            let expression = &expressions[*i];
            let value = match self.date_group {
                Some(group) if group.projection == *i => {
                    projected = Some((group.slot, outputs.values.len()));
                    expression.evaluate_matched_date(keys.group(group.slot)?, context)?
                }
                _ => expression.evaluate_matched(
                    &input,
                    context,
                    &self.outputs.values,
                    &outputs.values,
                )?,
            };
            outputs.values.push(value);
        }
        // All projection errors precede group preparation. Bind the key
        // straight from its result owner before publishing the measures.
        let column;
        let replaced;
        let groups = if let Some((slot, output)) = projected {
            column = native_relational_expression::keys(&outputs.values[output], context)?;
            replaced = keys.with_projected_group(slot, &column)?;
            &replaced
        } else {
            keys
        };
        let values = assemble(&self.outputs.values, outputs, keys.len())?;
        aggregate.consume_projected_matches(groups, &values, dtype, context, batch_rows)
    }
}

fn assemble<T>(
    fields: &[(T, String)],
    columns: ReservedVec<ArrayRef>,
    rows: usize,
) -> Result<ArrayRef> {
    if fields.len() != columns.values.len() {
        return Err(failed("matched measure column count changed"));
    }
    let (columns, _ownership) = columns.into_parts();
    StructArray::try_new(
        fields
            .iter()
            .map(|(_, name)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        rows,
        Validity::NonNullable,
    )
    .map(IntoArray::into_array)
    .map_err(vortex_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::{
        arrays::{DecimalArray, ExtensionArray, PrimitiveArray},
        dtype::DecimalDType,
    };
    use vortex::extension::datetime::{Date, TimeUnit};

    #[test]
    fn carried_domains_keep_proved_narrow_build_coefficients_for_selection() {
        use crate::native_provider_memory::decimal::parts_fixture;
        use vortex::{
            array::{VortexSessionExecute as _, arrays::SliceArray},
            encodings::fastlanes::BitPackedData,
        };

        let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let dtype = DecimalDType::new(15, 2);
                let mut execution = context.native_session().create_execution_ctx();
                let part = |array| {
                    StructArray::from_fields(&[("price", array)])
                        .unwrap()
                        .into_array()
                };
                let packed = BitPackedData::encode(
                    &PrimitiveArray::from_iter((0..8192_i32).map(|x| x % 29)).into_array(),
                    5,
                    &mut execution,
                )
                .unwrap()
                .into_array();
                let domain = parts_fixture(packed, dtype);
                let first = part(
                    SliceArray::try_new(domain.clone(), 37..44)
                        .unwrap()
                        .into_array(),
                );
                let second = part(
                    SliceArray::try_new(domain.clone(), 8000..8002)
                        .unwrap()
                        .into_array(),
                );
                let fields = [("price".to_owned(), domain.dtype().clone())];
                let mut build =
                    Source::try_new(&fields, &[&first, &second].into_iter(), context, |_| false)?
                        .unwrap();
                let group = Origin {
                    source: 1,
                    column: 0,
                };
                let before = context.memory().snapshot().reserved_bytes;
                assert!(!carry_groups(&[group], &[], 1, &mut build, 10, context)?);
                assert!(!carry_groups(
                    &[group],
                    &[group],
                    1,
                    &mut build,
                    9,
                    context
                )?);
                assert!(!carry_groups(
                    &[Origin {
                        source: 0,
                        column: 0
                    }],
                    &[],
                    0,
                    &mut build,
                    9,
                    context
                )?);
                assert!(carry_groups(&[group], &[], 1, &mut build, 9, context)?);
                assert!(build.validated(0, 9).is_none());
                assert_eq!(before, context.memory().snapshot().reserved_bytes);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }

    fn date_record<const N: usize>(days: [Option<i32>; N]) -> ArrayRef {
        let dates = ExtensionArray::new(
            Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
            PrimitiveArray::from_option_iter(days).into_array(),
        );
        StructArray::from_fields(&[("day", dates.into_array())])
            .unwrap()
            .into_array()
    }

    #[test]
    fn matched_date_extraction_uses_only_validated_positions_and_releases_owners() {
        use crate::local_primitives::{
            native_relational_expression::{Expression, Kind, scalar},
            native_relational_keys::{Cell, KeyColumn},
            native_relational_matches::{Frame, Input},
        };
        use shardloom_core::temporal::operations::{Kernel, Operation, Part};
        use vortex::array::dtype::PType;

        let input = date_record([Some(-1), None, Some(0), Some(11_016)]);
        let dtype = DType::Extension(Date::new(TimeUnit::Days, Nullability::Nullable).erased());
        let calendar = crate::native_temporal::temporal_dtype(&dtype).unwrap();
        let kernel = Kernel::bind(Operation::Extract(Part::Year), calendar, None).unwrap();
        let mut expression = Expression::new(
            DType::Primitive(PType::I64, Nullability::Nullable),
            Kind::Function {
                function: scalar::Function::Temporal {
                    kernel: Box::new(kernel),
                    second: scalar::TemporalArgument::None,
                },
                args: vec![Expression::new(dtype.clone(), Kind::Column("day".into()))],
            },
        );
        assert_eq!(expression.matched_date_operand(), Some(("day", &dtype)));
        expression.reuse_output = Some(0);
        assert!(expression.matched_date_operand().is_none());
        expression.reuse_output = None;
        let token = CancellationToken::default();
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let test = session.with_native_execution_context(&token, |ctx| {
            let origins = [Origin {
                source: 0,
                column: 0,
            }];
            let fields = [("day".to_owned(), dtype)];
            {
                let output = expression.evaluate(&input, ctx)?;
                let years = native_relational_expression::keys(&output, ctx)?;
                for (row, year) in [Some(1969), None, Some(1970), Some(2000)]
                    .into_iter()
                    .enumerate()
                {
                    assert_eq!(
                        years.raw_cell(row)?,
                        year.map_or(Cell::Null, Cell::NonnegativeInteger)
                    );
                }
            }
            let source =
                Source::try_new(&fields, &std::iter::once(&input), ctx, |_| false)?.unwrap();
            let bad = Frame::extend(None, &[0, 4], None, ctx)?;
            let mut invalid = Input::new(&source, &[], &bad, &origins, ctx)?;
            assert!(invalid.validate(&origins, &[], None, ctx).is_err());
            // A second segment has its own validity and coordinates. Visit
            // both in nonmonotonic order with repeated dates and NULLs.
            let second = date_record([Some(-1), None, Some(0)]);
            let source =
                Source::try_new(&fields, &[&input, &second].into_iter(), ctx, |_| false)?.unwrap();
            let frame = Frame::extend(None, &[3, 6, 3, 5, 4], None, ctx)?;
            let mut matched = Input::new(&source, &[], &frame, &origins, ctx)?;
            matched.validate(&origins, &[], None, ctx)?;
            let keys = matched.bind_keys()?;
            let date = keys.group(0)?;
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            assert!(expression.evaluate_matched_date(date, ctx).is_err());
            drop(pressure);
            {
                let output = expression.evaluate_matched_date(date, ctx)?;
                let years = native_relational_expression::keys(&output, ctx)?;
                assert!(keys.with_projected_group(0, &KeyColumn::Null(4)).is_err());
                assert!(keys.with_projected_group(1, &years).is_err());
                let projected = keys.with_projected_group(0, &years)?;
                let view = projected.group(0)?;
                for (row, year) in [Some(2000), Some(1970), Some(2000), None, Some(1969)]
                    .into_iter()
                    .enumerate()
                {
                    let (column, pos) = view.at(row)?;
                    assert_eq!(
                        column.raw_cell(pos)?,
                        year.map_or(Cell::Null, Cell::NonnegativeInteger)
                    );
                }
            }
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            token.cancel();
            expression.evaluate_matched_date(date, ctx)
        });
        assert!(matches!(
            test,
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn only_repeated_group_keys_need_borrowable_storage_on_this_source() {
        let instant = ExtensionArray::new(
            Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
            PrimitiveArray::from_option_iter([Some(-1_i32), None, Some(2)]).into_array(),
        )
        .into_array();
        let amount = DecimalArray::from_option_iter(
            [Some(17_i128), Some(-33), None],
            DecimalDType::new(20, 2),
        )
        .into_array();
        let fields = [
            ("day".to_owned(), instant.dtype().clone()),
            ("price".to_owned(), amount.dtype().clone()),
        ];
        let batch = StructArray::from_fields(&[("day", instant), ("price", amount)])
            .unwrap()
            .into_array();
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let batches = [&batch, &batch].into_iter();
                let mut source = Source::try_new(&fields, &batches, context, |_| false)?.unwrap();
                let day = Origin {
                    source: 1,
                    column: 0,
                };
                let amount = Origin {
                    source: 1,
                    column: 1,
                };
                let other = Origin {
                    source: 0,
                    column: 1,
                };
                assert!(carry_groups(
                    &[day, other],
                    &[],
                    1,
                    &mut source,
                    6,
                    context
                )?);
                assert!(!carry_groups(&[day], &[], 1, &mut source, 5, context)?);
                assert!(!carry_groups(
                    &[day, amount],
                    &[amount],
                    1,
                    &mut source,
                    6,
                    context
                )?);
                assert!(source.validated(amount.column, 6).is_none());
                assert!(carry_groups(
                    &[day, amount],
                    &[],
                    1,
                    &mut source,
                    6,
                    context
                )?);
                assert!(carry_groups(&[other], &[], 0, &mut source, 6, context)?);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

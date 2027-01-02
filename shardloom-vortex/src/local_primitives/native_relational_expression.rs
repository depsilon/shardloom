//! Bound scalar kernels over native columns; no decoded row maps or JSON input.

use super::{
    native_capacity::ReservedVec,
    native_relational_batch::{failed, index_array, take_indices},
    native_relational_keys::{Cell, KeyColumn, KeyView},
    result_batch::{self, Value},
    vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::{BinaryOp, ComparisonOp, FloatPolicy, Result, UnaryOp};
use std::collections::BTreeMap;
use vortex::array::{
    ArrayRef, IntoArray, VortexSessionExecute as _,
    arrays::{ChunkedArray, ConstantArray, ListArray, PrimitiveArray, StructArray},
    dtype::{DType, Nullability, PType},
    memory::HostMemorySessionExt as _,
    scalar::Scalar,
    validity::Validity,
};

#[path = "native_relational_scalar.rs"]
pub(super) mod scalar;

#[path = "native_relational_spatial.rs"]
pub(super) mod spatial;
#[path = "native_relational_vector.rs"]
pub(super) mod vector;

#[path = "native_relational_variant.rs"]
pub(super) mod variant;

#[path = "native_relational_predicate_block.rs"]
mod predicate_block;

#[path = "native_relational_expression_reuse.rs"]
mod reuse;
#[path = "native_relational_expression_text_membership.rs"]
mod text_membership;

#[path = "native_relational_expression_decimal.rs"]
mod decimal;
#[path = "native_relational_expression_numeric.rs"]
mod numeric;

#[path = "native_relational_expression_selection.rs"]
mod selection;

#[cfg(test)]
#[path = "native_relational_expression_selection_tests.rs"]
mod selection_tests;

#[path = "native_relational_expression_chunk.rs"]
mod chunk;

pub(super) use predicate_block::Recipe as FilterRecipe;

pub(super) const PREPARATION_BYTES: usize = 4096;

enum BoundProgram {
    Numeric(Box<chunk::NumericChunkProgram>),
    Decimal(Box<decimal::Program>),
}

const _: () = assert!(
    std::mem::size_of::<Expression>() + std::mem::size_of::<decimal::Program>() + 256
        <= PREPARATION_BYTES
);

/// Completed values can cover the whole projection or just the ordered
/// subset owned by a matched page. Every lookup uses the original bound
/// index and only the prefix already evaluated for this exact row set.
pub(super) enum Completed<'a> {
    Dense(&'a [ArrayRef]),
    Matched {
        outputs: &'a [(usize, String)],
        values: &'a [ArrayRef],
    },
}

impl Completed<'_> {
    fn get(&self, index: usize) -> Option<&ArrayRef> {
        match self {
            Self::Dense(values) => values.get(index),
            Self::Matched { outputs, values } => {
                let slot = outputs.binary_search_by_key(&index, |(at, _)| *at).ok()?;
                values.get(slot)
            }
        }
    }
}

pub(super) struct Expression {
    pub(super) dtype: DType,
    pub(super) kind: Kind,
    recipe: Option<Box<FilterRecipe>>,
    program: Option<BoundProgram>,
    pub(super) reuse_output: Option<usize>,
}

// Each bound expression already owns this admission credit. The finite program
// owns at most eight bounded column names; child expressions are charged apart.
const _: () = assert!(
    std::mem::size_of::<Expression>() + predicate_block::MAX_RETAINED_BYTES + 256
        <= PREPARATION_BYTES
);

pub(super) enum Kind {
    Column(String),
    Literal(Scalar),
    List(Vec<Expression>),
    Struct(Vec<Expression>),
    Unary(UnaryOp, Box<Expression>),
    Binary(Box<Expression>, BinaryOp, Box<Expression>),
    Compare(Box<Expression>, ComparisonOp, Box<Expression>),
    Conditional(Box<Expression>, Box<Expression>, Box<Expression>),
    Coalesce(Vec<Expression>),
    NullIf(Box<Expression>, Box<Expression>),
    Cast {
        input: Box<Expression>,
        tolerant: bool,
        temporal: Option<Box<scalar::TemporalCast>>,
    },
    Function {
        function: scalar::Function,
        args: Vec<Expression>,
    },
}

impl Expression {
    /// Normalized operands for consumers that require a bare physical
    /// column and a same-domain literal. Keep casts and the bound tree intact.
    pub(super) fn column_comparison(&self) -> Option<(&str, &DType, ComparisonOp, &Scalar)> {
        let Kind::Compare(left, op, right) = &self.kind else {
            return None;
        };
        if left.dtype.as_nonnullable() != right.dtype.as_nonnullable() {
            return None;
        }
        match (&left.kind, &right.kind) {
            (Kind::Column(name), Kind::Literal(value)) => Some((name, &left.dtype, *op, value)),
            (Kind::Literal(value), Kind::Column(name)) => {
                Some((name, &right.dtype, predicate_block::reverse(*op), value))
            }
            _ => None,
        }
    }

    /// A strict integer widening preserves order, equality and NULLs for
    /// every input. Check the literal against the original physical domain
    /// before erasing the cast. Never move an expression that can fail.
    fn invertible_widening(&self, literal: &Self) -> bool {
        let Kind::Cast {
            input,
            tolerant: false,
            temporal: None,
        } = &self.kind
        else {
            return false;
        };
        let (DType::Primitive(from, before), DType::Primitive(to, after), Kind::Literal(value)) =
            (&input.dtype, &self.dtype, &literal.kind)
        else {
            return false;
        };
        matches!(input.kind, Kind::Column(_))
            && before == after
            && from.is_int()
            && to.is_int()
            && from.byte_width() < to.byte_width()
            && (!from.is_signed_int() || to.is_signed_int())
            && value.is_valid()
            && value.dtype().is_int()
            && value.cast(&input.dtype).is_ok()
    }

    /// Fold only a successful, same-domain integer operation. On failure
    /// retain the original kernel so unselected rows never raise an error.
    pub(super) fn integer_literal(&self, op: BinaryOp, right: &Self) -> Option<Scalar> {
        let (Kind::Literal(a), Kind::Literal(b)) = (&self.kind, &right.kind) else {
            return None;
        };
        if self.dtype != right.dtype
            || !matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply)
        {
            return None;
        }
        match self.dtype {
            DType::Primitive(PType::I64, Nullability::NonNullable) => {
                let (a, b) = (
                    a.as_primitive().as_::<i64>()?,
                    b.as_primitive().as_::<i64>()?,
                );
                let result = integer_binary(a.into(), op, b.into()).ok()?;
                signed_result(result).ok().map(Scalar::from)
            }
            DType::Primitive(PType::U64, Nullability::NonNullable) => {
                let (a, b) = (
                    a.as_primitive().as_::<u64>()?,
                    b.as_primitive().as_::<u64>()?,
                );
                let result = integer_binary(a.into(), op, b.into()).ok()?;
                unsigned_result(result).ok().map(Scalar::from)
            }
            _ => None,
        }
    }

    /// Bind one expression for the scan provider, the block evaluator and
    /// ordinary typed execution. Both operands have passed compatibility checks.
    pub(super) fn comparison(left: Box<Self>, op: ComparisonOp, right: Box<Self>) -> Kind {
        let (cast, op, literal) = if left.invertible_widening(&right) {
            (left, op, right)
        } else if right.invertible_widening(&left) {
            (right, predicate_block::reverse(op), left)
        } else {
            return Kind::Compare(left, op, right);
        };
        let Kind::Cast { input, .. } = cast.kind else {
            unreachable!("checked widening cast")
        };
        Kind::Compare(input, op, literal)
    }

    pub(super) fn new(dtype: DType, kind: Kind) -> Self {
        let mut expression = Self {
            dtype,
            kind,
            recipe: None,
            program: None,
            reuse_output: None,
        };
        expression.recompile();
        expression
    }

    fn recompile(&mut self) {
        self.recipe = FilterRecipe::compile(self).map(Box::new);
        self.program = if self.recipe.is_some() {
            None
        } else if matches!(self.dtype, DType::Decimal(..)) {
            decimal::Program::compile(self).map(|p| BoundProgram::Decimal(Box::new(p)))
        } else {
            chunk::NumericChunkProgram::compile(self).map(|p| BoundProgram::Numeric(Box::new(p)))
        };
    }

    fn decimal_program(&self) -> Option<&decimal::Program> {
        match &self.program {
            Some(BoundProgram::Decimal(program)) => Some(program),
            _ => None,
        }
    }

    pub(in crate::local_primitives) fn split_conjuncts(self, out: &mut Vec<Self>) {
        if let Kind::Binary(left, BinaryOp::And, right) = self.kind {
            left.split_conjuncts(out);
            right.split_conjuncts(out);
        } else {
            out.push(self);
        }
    }

    pub(in crate::local_primitives) fn remap_columns(
        &mut self,
        map: &BTreeMap<String, String>,
    ) -> bool {
        let mapped = match &mut self.kind {
            Kind::Column(name) => {
                let Some(target) = map.get(name.as_str()) else {
                    return false;
                };
                name.clone_from(target);
                true
            }
            Kind::Literal(_) => true,
            Kind::Unary(_, child) | Kind::Cast { input: child, .. } => child.remap_columns(map),
            Kind::Binary(left, _, right)
            | Kind::Compare(left, _, right)
            | Kind::NullIf(left, right) => left.remap_columns(map) && right.remap_columns(map),
            Kind::Conditional(condition, yes, no) => {
                condition.remap_columns(map) && yes.remap_columns(map) && no.remap_columns(map)
            }
            Kind::List(children)
            | Kind::Struct(children)
            | Kind::Coalesce(children)
            | Kind::Function { args: children, .. } => {
                children.iter_mut().all(|child| child.remap_columns(map))
            }
        };
        if mapped {
            self.recompile();
        }
        mapped
    }

    pub(in crate::local_primitives) fn is_infallible_for_join_pushdown(
        &self,
        strict_floats: bool,
    ) -> bool {
        match &self.kind {
            Kind::Column(_) | Kind::Literal(_) => true,
            Kind::Unary(UnaryOp::Not, child) => {
                child.is_infallible_for_join_pushdown(strict_floats)
            }
            Kind::Unary(UnaryOp::IsNull | UnaryOp::IsNotNull, child) => {
                (!strict_floats || !matches!(child.dtype, DType::Primitive(p, _) if p.is_float()))
                    && child.is_infallible_for_join_pushdown(strict_floats)
            }
            Kind::Binary(left, BinaryOp::And | BinaryOp::Or, right) => {
                left.is_infallible_for_join_pushdown(strict_floats)
                    && right.is_infallible_for_join_pushdown(strict_floats)
            }
            Kind::Compare(left, _, right) => {
                if strict_floats
                    && (matches!(left.dtype, DType::Primitive(p, _) if p.is_float())
                        || matches!(right.dtype, DType::Primitive(p, _) if p.is_float()))
                {
                    return false;
                }
                left.is_infallible_for_join_pushdown(strict_floats)
                    && right.is_infallible_for_join_pushdown(strict_floats)
            }
            Kind::Function {
                function:
                    scalar::Function::Contains
                    | scalar::Function::StartsWith
                    | scalar::Function::EndsWith
                    // Its literal pattern was compiled when the expression was bound.
                    | scalar::Function::Regex(_),
                args,
            } => args
                .iter()
                .all(|arg| arg.is_infallible_for_join_pushdown(strict_floats)),
            _ => false,
        }
    }

    pub(super) fn filter_recipe(&self) -> Option<&FilterRecipe> {
        self.recipe.as_deref()
    }

    pub(super) fn has_descendant_reuse(&self) -> bool {
        self.any_reuse(&|_| true)
    }

    pub(super) fn any_reuse(&self, test: &impl Fn(usize) -> bool) -> bool {
        if let Some(index) = self.reuse_output {
            return test(index);
        }
        match &self.kind {
            Kind::Column(_) | Kind::Literal(_) => false,
            Kind::Unary(_, child) | Kind::Cast { input: child, .. } => child.any_reuse(test),
            Kind::Binary(left, _, right)
            | Kind::Compare(left, _, right)
            | Kind::NullIf(left, right) => left.any_reuse(test) || right.any_reuse(test),
            Kind::Conditional(condition, yes, no) => {
                condition.any_reuse(test) || yes.any_reuse(test) || no.any_reuse(test)
            }
            Kind::List(children)
            | Kind::Struct(children)
            | Kind::Coalesce(children)
            | Kind::Function { args: children, .. } => {
                children.iter().any(|child| child.any_reuse(test))
            }
        }
    }

    pub(super) fn visit_columns<'a>(
        &'a self,
        visit: &mut impl FnMut(&'a str) -> Result<()>,
    ) -> Result<()> {
        match &self.kind {
            Kind::Column(name) => visit(name),
            Kind::Literal(_) => Ok(()),
            Kind::Unary(_, child) | Kind::Cast { input: child, .. } => child.visit_columns(visit),
            Kind::Binary(left, _, right)
            | Kind::Compare(left, _, right)
            | Kind::NullIf(left, right) => {
                left.visit_columns(visit)?;
                right.visit_columns(visit)
            }
            Kind::Conditional(condition, yes, no) => {
                condition.visit_columns(visit)?;
                yes.visit_columns(visit)?;
                no.visit_columns(visit)
            }
            Kind::Coalesce(children)
            | Kind::List(children)
            | Kind::Struct(children)
            | Kind::Function { args: children, .. } => {
                for child in children {
                    child.visit_columns(visit)?;
                }
                Ok(())
            }
        }
    }

    /// A unary temporal extraction over Date32 can read a validated key
    /// view in match order. The bound kernel still owns calendar semantics.
    /// Reuse links require the complete projection environment.
    pub(super) fn matched_date_operand(&self) -> Option<(&str, &DType)> {
        let Kind::Function {
            function:
                scalar::Function::Temporal {
                    second: scalar::TemporalArgument::None,
                    ..
                },
            args,
        } = &self.kind
        else {
            return None;
        };
        let [arg] = args.as_slice() else {
            return None;
        };
        let Kind::Column(name) = &arg.kind else {
            return None;
        };
        if self.dtype != DType::Primitive(PType::I64, arg.dtype.nullability())
            || self.has_descendant_reuse()
            || !matches!(
                crate::native_temporal::temporal_dtype(&arg.dtype)?.kind(),
                shardloom_core::temporal::TemporalKind::Date32
            )
        {
            return None;
        }
        Some((name, &arg.dtype))
    }

    pub(super) fn evaluate_matched_date(
        &self,
        view: KeyView<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let Kind::Function {
            function:
                scalar::Function::Temporal {
                    kernel,
                    second: scalar::TemporalArgument::None,
                },
            ..
        } = &self.kind
        else {
            return Err(failed("matched temporal function is absent"));
        };
        let result = self.date_parts(view, kernel, context)?;
        self.checked_result(result, view.len(), context)
    }

    /// Both projections own an I64 output in consumer order. Keep Date32
    /// days in their original storage and let the bound calendar kernel
    /// apply the same domain checks as scalar evaluation.
    fn date_parts(
        &self,
        view: KeyView<'_>,
        kernel: &shardloom_core::temporal::operations::Kernel,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        result_batch::build_numeric_column::<i64>(
            &self.dtype,
            view.len(),
            &context.native_session().host_allocator(),
            |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let (column, at) = view.at(row)?;
                if column.is_null(at)? {
                    return Ok(None);
                }
                let KeyColumn::Date(days) = column else {
                    return Err(failed(
                        "temporal function requires its declared logical domain",
                    ));
                };
                if days.ptype() != PType::I32 {
                    return Err(failed("Date32 requires signed 32-bit storage"));
                }
                let value = days.primitive().as_slice::<i32>()[at];
                kernel.apply(i64::from(value), None).map(Some)
            },
        )
    }

    pub(super) fn evaluate(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        self.evaluate_in_scope(input, context, None)
    }

    /// Only the current projection supplies completed outputs from this exact
    /// input. Selected sub-inputs and lazy branches use ordinary `evaluate`.
    pub(super) fn evaluate_reusing(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        completed: &[ArrayRef],
    ) -> Result<ArrayRef> {
        self.evaluate_in_scope(input, context, Some(&Completed::Dense(completed)))
    }

    pub(super) fn evaluate_matched(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        outputs: &[(usize, String)],
        values: &[ArrayRef],
    ) -> Result<ArrayRef> {
        self.evaluate_in_scope(
            input,
            context,
            Some(&Completed::Matched { outputs, values }),
        )
    }

    fn evaluate_in_scope(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        completed: Option<&Completed<'_>>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        if let Some((completed, index)) = completed.zip(self.reuse_output) {
            return self.completed_result(completed, index, input.len(), context);
        }
        if let Some(recipe) = &self.recipe {
            let result = recipe.evaluate(self, input, context)?;
            return self.checked_result(result, input.len(), context);
        }
        if let Some(BoundProgram::Numeric(program)) = &self.program
            && (completed.is_none() || !self.has_descendant_reuse())
        {
            let result = program.evaluate(self, input, context)?;
            return self.checked_result(result, input.len(), context);
        }
        let result = self.evaluate_kind(input, context, completed)?;
        self.checked_result(result, input.len(), context)
    }

    fn evaluate_kind(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        completed: Option<&Completed<'_>>,
    ) -> Result<ArrayRef> {
        let result = match &self.kind {
            Kind::Column(name) => super::logical_field_from_native_array(input, name)?,
            Kind::Literal(scalar) => self.literal_array(scalar, input.len(), context)?,
            Kind::List(children) | Kind::Struct(children) => {
                self.construct(input, context, children)?
            }
            Kind::Unary(op, expression) => {
                self.evaluate_unary(input, context, completed, *op, expression)?
            }
            Kind::Binary(left, op, right) => {
                self.evaluate_binary(input, context, completed, left, *op, right)?
            }
            Kind::Compare(left, op, right) => {
                self.evaluate_compare(input, context, completed, left, *op, right)?
            }
            Kind::Conditional(condition, yes, no) => {
                if let Some(output) =
                    chunk::evaluate_conditional_fast(self, condition, yes, no, input, context)?
                {
                    output
                } else {
                    let selected = condition.filter_rows(input, context)?;
                    self.select(input, context, yes, no, selected)?
                }
            }
            Kind::Coalesce(expressions) => {
                if let Some(output) = numeric::coalesce(self, input, context, expressions)? {
                    output
                } else {
                    self.coalesce(input, context, expressions)?
                }
            }
            Kind::NullIf(left, right) => self.null_if(input, context, left, right)?,
            Kind::Cast {
                input: expression,
                tolerant,
                temporal,
            } => {
                if let Some(output) = chunk::evaluate_cast_fast(
                    self,
                    expression,
                    *tolerant,
                    temporal.as_deref(),
                    input,
                    context,
                )? {
                    output
                } else {
                    let values = keys(&expression.evaluate(input, context)?, context)?;
                    let mut scratch = context.memory().reserve(0)?;
                    self.build(input.len(), context, |row| {
                        scalar::cast(
                            values.raw_cell(row)?,
                            &self.dtype,
                            *tolerant,
                            temporal.as_deref(),
                            &mut scratch,
                            context.float_policy(),
                        )
                    })?
                }
            }
            Kind::Function { function, args } => {
                self.evaluate_function(input, context, function, args, completed)?
            }
        };
        Ok(result)
    }

    fn evaluate_unary(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        completed: Option<&Completed<'_>>,
        op: UnaryOp,
        expression: &Self,
    ) -> Result<ArrayRef> {
        if let Some(output) =
            chunk::evaluate_unary_fast(self, op, expression, input, context, completed)?
        {
            return Ok(output);
        }
        let array = expression.evaluate_in_scope(input, context, completed)?;
        if super::native_payload::is_nested(array.dtype())
            && matches!(op, UnaryOp::IsNull | UnaryOp::IsNotNull)
        {
            let valid = parent_validity(&array, context)?;
            self.build(input.len(), context, |row| {
                Ok(Value::Bool(valid.value(row) == (op == UnaryOp::IsNotNull)))
            })
        } else {
            let values = keys(&array, context)?;
            self.build(input.len(), context, |row| unary(op, values.raw_cell(row)?))
        }
    }

    fn evaluate_compare(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        completed: Option<&Completed<'_>>,
        left: &Self,
        op: ComparisonOp,
        right: &Self,
    ) -> Result<ArrayRef> {
        if let Some(output) =
            chunk::evaluate_compare_fast(self, left, op, right, input, context, completed)?
        {
            return Ok(output);
        }
        let left = keys(&left.evaluate_in_scope(input, context, completed)?, context)?;
        let right = keys(
            &right.evaluate_in_scope(input, context, completed)?,
            context,
        )?;
        let decimal =
            matches!(left, KeyColumn::Decimal(_)) || matches!(right, KeyColumn::Decimal(_));
        self.build(input.len(), context, |row| {
            if left.is_null(row)? || right.is_null(row)? {
                return Ok(Value::Null);
            }
            let order = if decimal {
                super::native_relational_keys::compare_numeric_cells(
                    &left.cell(row)?,
                    &right.cell(row)?,
                )?
            } else {
                left.compare_at(row, &right, row)?
            };
            Ok(Value::Bool(compare(order, op)))
        })
    }

    fn evaluate_binary(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        completed: Option<&Completed<'_>>,
        left: &Self,
        op: BinaryOp,
        right: &Self,
    ) -> Result<ArrayRef> {
        if op == BinaryOp::Or
            && let Some(output) = text_membership::evaluate(self, input, context, completed)?
        {
            return Ok(output);
        }
        if op == BinaryOp::Multiply
            && matches!(self.program, Some(BoundProgram::Decimal(_)))
            && let Some(output) =
                decimal::adjusted_product((left, right), self, input, context, completed)?
        {
            return Ok(output);
        }
        if let Some(output) =
            numeric::scalar_operand(self, input, context, completed, left, op, right)?
        {
            return Ok(output);
        }
        let left_values = keys(&left.evaluate_in_scope(input, context, completed)?, context)?;
        let right_values = keys(
            &right.evaluate_in_scope(input, context, completed)?,
            context,
        )?;
        if let Some(output) =
            predicate_block::combine(&left_values, op, &right_values, &self.dtype, context)?
        {
            return Ok(output);
        }
        if let Some(program) = self.decimal_program()
            && let Some(output) = decimal::binary(
                (&left_values, &left.dtype),
                program,
                (&right_values, &right.dtype),
                &self.dtype,
                context,
            )?
        {
            return Ok(output);
        }
        if let Some(output) =
            numeric::binary(&left_values, op, &right_values, &self.dtype, context)?
        {
            return Ok(output);
        }
        self.build(input.len(), context, |row| {
            binary_with_float_policy(
                left_values.raw_cell(row)?,
                op,
                right_values.raw_cell(row)?,
                &left.dtype,
                &right.dtype,
                &self.dtype,
                context.float_policy(),
            )
        })
    }

    fn evaluate_function(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        function: &scalar::Function,
        args: &[Self],
        completed: Option<&Completed<'_>>,
    ) -> Result<ArrayRef> {
        if matches!(function, scalar::Function::ListLength) {
            use vortex::expr::ArrayExprExt as _;
            let array = args[0].evaluate_in_scope(input, context, completed)?;
            if array.dtype() == &DType::Null {
                return cast(&array, &self.dtype, context);
            }
            context.check_cancelled()?;
            // Apply constructs a lazy function over the complete list. Resolve
            // only its lengths here so a retained count cannot pin the values.
            let mut execution = context.native_session().create_execution_ctx();
            return array
                .apply(&vortex::expr::list_length(vortex::expr::root()))
                .and_then(|lengths| lengths.execute::<PrimitiveArray>(&mut execution))
                .map(IntoArray::into_array)
                .map_err(vortex_error);
        }
        if let scalar::Function::Variant(kernel) = function {
            let value = args[0].evaluate_in_scope(input, context, completed)?;
            return kernel.evaluate(&value, &self.dtype, context);
        }
        if let scalar::Function::Spatial(kernel) = function {
            let mut values = ReservedVec::new(context.memory())?;
            values.reserve(args.len())?;
            for arg in args {
                values
                    .values
                    .push(arg.evaluate_in_scope(input, context, completed)?);
            }
            return kernel.evaluate(&values.values, input.len(), &self.dtype, context);
        }
        if let scalar::Function::Vector(kernel) = function {
            // Rich arguments retain native arrays. Converting them to scalar
            // key owners first would reject list/extension storage and observe
            // values before the vector family's parent/component masks.
            let mut values = ReservedVec::new(context.memory())?;
            values.reserve(args.len())?;
            for arg in args {
                values
                    .values
                    .push(arg.evaluate_in_scope(input, context, completed)?);
            }
            return kernel.evaluate(&values.values, &self.dtype, context);
        }
        let mut values = ReservedVec::new(context.memory())?;
        values.reserve(args.len())?;
        for arg in args {
            values.values.push(keys(
                &arg.evaluate_in_scope(input, context, completed)?,
                context,
            )?);
        }
        if let scalar::Function::Temporal {
            kernel,
            second: scalar::TemporalArgument::None,
        } = function
            && matches!(self.dtype, DType::Primitive(PType::I64, _))
            && let [date @ KeyColumn::Date(days)] = values.values.as_slice()
            && days.ptype() == PType::I32
            && date.len() == input.len()
        {
            return self.date_parts(KeyView::Direct(date), kernel, context);
        }
        if let Some(output) =
            function.evaluate_prepared(self, &values.values, input.len(), context)?
        {
            return Ok(output);
        }
        let mut scratch = context.memory().reserve(0)?;
        self.build(input.len(), context, |row| {
            function.evaluate(&values.values, row, &self.dtype, &mut scratch)
        })
    }

    fn completed_result(
        &self,
        completed: &Completed<'_>,
        index: usize,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let result = completed
            .get(index)
            .ok_or_else(|| failed("prepared expression reuse precedes its output"))?;
        observe_computation!(also_debug; expression_output_reuses += 1);
        self.checked_result(result.clone(), rows, context)
    }

    fn literal_array(
        &self,
        scalar: &Scalar,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if crate::native_payload_schema::temporal_storage(&self.dtype).is_some() {
            // The pinned provider reduces Extension(Constant(storage)) through
            // a calendar scalar with a narrower domain. A later take (including
            // result ownership) can panic for valid Date32/Int64 values. Keep
            // these literals in credited buffers under their native dtype.
            let value = scalar
                .as_primitive()
                .as_::<i64>()
                .ok_or_else(|| failed("temporal literal has invalid primitive storage"))?;
            self.build(rows, context, |_| Ok(Value::Int(value)))
        } else {
            Ok(ConstantArray::new(scalar.clone(), rows).into_array())
        }
    }

    fn checked_result(
        &self,
        result: ArrayRef,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        if result.dtype() != &self.dtype || result.len() != rows {
            return Err(failed(
                "scalar expression changed its bound schema or row count",
            ));
        }
        observe_computation!(
            expression_results += 1,
            expression_result_rows += rows as u64
        );
        Ok(result)
    }

    fn construct(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        children: &[Expression],
    ) -> Result<ArrayRef> {
        if let Some(array) = self.floating_literal_list(children, input.len(), context)? {
            return Ok(array);
        }
        let _metadata = crate::native_payload_schema::reserve_metadata(&self.dtype, context)?;
        let mut arrays = ReservedVec::new(context.memory())?;
        arrays.reserve(children.len())?;
        for child in children {
            let array = child.evaluate(input, context)?;
            arrays
                .values
                .push(if let DType::List(element, _) = &self.dtype {
                    cast(&array, element, context)?
                } else {
                    array
                });
        }
        let (arrays, _ownership) = arrays.into_parts();
        match &self.dtype {
            DType::Struct(fields, _) => StructArray::try_new(
                fields.names().clone(),
                arrays,
                input.len(),
                Validity::NonNullable,
            )
            .map(IntoArray::into_array)
            .map_err(vortex_error),
            DType::List(element, _) => {
                let count = input
                    .len()
                    .checked_mul(children.len())
                    .ok_or_else(|| failed("list constructor cardinality overflow"))?;
                let values = if count == 0 {
                    super::native_payload::defaults(element, 0, context)?
                } else {
                    let values = ChunkedArray::try_new(arrays, element.as_ref().clone())
                        .map_err(vortex_error)?
                        .into_array();
                    let indices = take_indices(values.len(), count, false, context, |index| {
                        Ok(Some(
                            index / children.len() + (index % children.len()) * input.len(),
                        ))
                    })?;
                    super::native_relational_batch::take_column(
                        &values, &indices, element, context,
                    )?
                };
                let offsets = result_batch::build_column_with_float_policy(
                    &DType::Primitive(PType::U64, Nullability::NonNullable),
                    input
                        .len()
                        .checked_add(1)
                        .ok_or_else(|| failed("list constructor offset overflow"))?,
                    &context.native_session().host_allocator(),
                    context.float_policy(),
                    |row| {
                        if row.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        Ok(Value::UInt(
                            u64::try_from(row * children.len()).map_err(vortex_error)?,
                        ))
                    },
                )?;
                ListArray::try_new(
                    values,
                    offsets,
                    Validity::NonNullable,
                    &mut context.native_session().create_execution_ctx(),
                )
                .map(IntoArray::into_array)
                .map_err(vortex_error)
            }
            _ => Err(failed(
                "constructor requires its bound list or struct schema",
            )),
        }
    }

    fn floating_literal_list(
        &self,
        children: &[Expression],
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        use vortex::array::{
            arrays::ListViewArray,
            scalar::{PValue, ScalarValue},
        };
        let DType::List(element, _) = &self.dtype else {
            return Ok(None);
        };
        if !matches!(element.as_ref(), DType::Primitive(PType::F64, _))
            || !children.iter().all(|child| {
                matches!(&child.kind, Kind::Literal(value)
                if matches!(value.value(), None | Some(ScalarValue::Primitive(PValue::F64(_)))))
            })
        {
            return Ok(None);
        }
        let allocator = crate::owned_buffers::with_credit(
            context.native_session().host_allocator(),
            crate::native_payload_schema::reserve_metadata(&self.dtype, context)?,
        );
        // One admitted immutable child backs every row; no composite Scalar
        // cloning and no child expression evaluated across the whole input.
        let values = result_batch::build_column_with_float_policy(
            element,
            children.len(),
            &allocator,
            context.float_policy(),
            |index| {
                if index.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let Kind::Literal(value) = &children[index].kind else {
                    unreachable!("literal list");
                };
                Ok(match value.value() {
                    None => Value::Null,
                    Some(ScalarValue::Primitive(PValue::F64(value))) => Value::Float(*value),
                    _ => unreachable!("floating literal"),
                })
            },
        )?;
        let count = u64::try_from(children.len()).map_err(vortex_error)?;
        let array = ListViewArray::try_new(
            values,
            ConstantArray::new(Scalar::from(0u64), rows).into_array(),
            ConstantArray::new(Scalar::from(count), rows).into_array(),
            Validity::NonNullable,
            &mut context.native_session().create_execution_ctx(),
        )
        .map_err(vortex_error)?
        .into_array();
        crate::owned_buffers::retain_empty_array_credit(array, &allocator)
            .map(Some)
            .map_err(vortex_error)
    }

    fn null_if(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        left: &Expression,
        right: &Expression,
    ) -> Result<ArrayRef> {
        let array = left.evaluate(input, context)?;
        let left = keys(&array, context)?;
        let right = keys(&right.evaluate(input, context)?, context)?;
        if super::native_payload::is_nested(&self.dtype) {
            let indices = take_indices(array.len(), input.len(), true, context, |row| {
                Ok((!left.equals_at(row, &right, row, false)?).then_some(row))
            })?;
            super::native_relational_batch::take_column(&array, &indices, &self.dtype, context)
        } else {
            let mut execution = context.native_session().create_execution_ctx();
            self.build(input.len(), context, |row| {
                if left.equals_at(row, &right, row, false)? {
                    Ok(Value::Null)
                } else {
                    result_batch::scalar_value(&array, row, &mut execution)
                }
            })
        }
    }

    fn build<'a>(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        mut value: impl FnMut(usize) -> Result<Value<'a>>,
    ) -> Result<ArrayRef> {
        if super::native_payload::is_nested(&self.dtype) {
            if rows != 0 {
                return Err(failed("nested expressions require native selected values"));
            }
            return super::native_payload::defaults(&self.dtype, 0, context);
        }
        if self.dtype == DType::Null {
            return Ok(ConstantArray::new(Scalar::null(DType::Null), rows).into_array());
        }
        result_batch::build_expression_column(
            &self.dtype,
            rows,
            &context.native_session().host_allocator(),
            context.float_policy(),
            |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                value(row)
            },
        )
    }
}

pub(super) fn keys(array: &ArrayRef, context: &NativeExecutionContext<'_>) -> Result<KeyColumn> {
    #[cfg(all(test, debug_assertions))]
    if array.as_opt::<vortex::array::arrays::Constant>().is_some() {
        super::native_relational_observation::record(|counts| {
            counts.expression_literal_key_rows += array.len() as u64;
        });
    }
    KeyColumn::values_with_float_policy(
        array,
        &mut context.native_session().create_execution_ctx(),
        context.memory(),
        context.cancellation(),
        context.float_policy(),
    )
}

/// SQL predicates consume only valid true bits. A materialized Boolean column
/// already has a packed buffer. Allocate only when validity must be applied.
pub(super) fn true_mask(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<vortex::mask::Mask> {
    use vortex::mask::Mask;

    context.check_cancelled()?;
    let mask = match keys(array, context)? {
        KeyColumn::Null(rows) => Mask::new_false(rows),
        KeyColumn::Boolean { values, valid } => crate::native_mask::truth(
            &values,
            &valid,
            None,
            &context.native_session().host_allocator(),
            |message| failed(&message),
            || context.check_cancelled(),
        )?,
        _ => return Err(failed("predicate requires a Boolean input column")),
    };
    context.check_cancelled()?;
    Ok(mask)
}

/// Parent validity does not require preparing nested coordinates or child keys.
pub(super) fn parent_validity(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<vortex::mask::Mask> {
    context.check_cancelled()?;
    let valid = array
        .validity()
        .map_err(vortex_error)?
        .execute_mask(
            array.len(),
            &mut context.native_session().create_execution_ctx(),
        )
        .map_err(vortex_error)?;
    context.check_cancelled()?;
    Ok(valid)
}

fn cast(array: &ArrayRef, dtype: &DType, context: &NativeExecutionContext<'_>) -> Result<ArrayRef> {
    if array.dtype() == &DType::Null {
        Ok(ConstantArray::new(Scalar::null(dtype.as_nullable()), array.len()).into_array())
    } else if super::native_relational_batch::float16_promotion(array.dtype(), dtype) {
        super::native_relational_batch::promote_float16(
            array,
            dtype,
            context.float_policy(),
            context,
        )
    } else if matches!(dtype, DType::Decimal(..))
        && array.dtype().as_nonnullable() != dtype.as_nonnullable()
    {
        // Precision/scale promotion can allocate. Keep it in the same fallible
        // result allocator as explicit casts, after selecting the live branch.
        let values = keys(array, context)?;
        let mut scratch = context.memory().reserve(0)?;
        result_batch::build_column_with_float_policy(
            dtype,
            array.len(),
            &context.native_session().host_allocator(),
            context.float_policy(),
            |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                scalar::cast(
                    values.raw_cell(row)?,
                    dtype,
                    false,
                    None,
                    &mut scratch,
                    context.float_policy(),
                )
            },
        )
    } else {
        use vortex::array::builtins::ArrayBuiltins as _;
        array.cast(dtype.clone()).map_err(vortex_error)
    }
}

pub(super) fn compare(order: std::cmp::Ordering, op: ComparisonOp) -> bool {
    match op {
        ComparisonOp::Eq => order.is_eq(),
        ComparisonOp::NotEq => !order.is_eq(),
        ComparisonOp::Lt => order.is_lt(),
        ComparisonOp::LtEq => !order.is_gt(),
        ComparisonOp::Gt => order.is_gt(),
        ComparisonOp::GtEq => !order.is_lt(),
    }
}

fn unary(op: UnaryOp, value: Cell) -> Result<Value<'static>> {
    Ok(match (op, value) {
        (UnaryOp::IsNull, value) => Value::Bool(value == Cell::Null),
        (UnaryOp::IsNotNull, value) => Value::Bool(value != Cell::Null),
        (_, Cell::Null) => Value::Null,
        (UnaryOp::Not, Cell::Boolean(value)) => Value::Bool(!value),
        (UnaryOp::Negate, Cell::Float(bits)) => Value::Float(
            shardloom_core::float_policy::canonicalize_f64_result(-f64::from_bits(bits)),
        ),
        (UnaryOp::Negate, Cell::Decimal(value, dtype)) => Value::Decimal(-value, dtype),
        (UnaryOp::Negate, value) => {
            Value::Int(i64::try_from(-integer(&value)?).map_err(vortex_error)?)
        }
        _ => return Err(failed("unary expression received an incompatible value")),
    })
}

pub(super) fn binary_with_float_policy(
    left: Cell,
    op: BinaryOp,
    right: Cell,
    left_dtype: &DType,
    right_dtype: &DType,
    dtype: &DType,
    float_policy: FloatPolicy,
) -> Result<Value<'static>> {
    if matches!(op, BinaryOp::And | BinaryOp::Or) {
        return boolean(left, op, right);
    }
    if left == Cell::Null || right == Cell::Null {
        return Ok(Value::Null);
    }
    if let DType::Decimal(dtype, _) = dtype {
        let value = |cell: &Cell| match cell {
            Cell::Decimal(value, _) => Ok(*value),
            other => integer(other),
        };
        let result = scalar::decimal_operand(value(&left)?, left_dtype)?
            .checked_binary(op, scalar::decimal_operand(value(&right)?, right_dtype)?)?;
        return Ok(Value::Decimal(result.value(), *dtype));
    }
    if matches!(dtype, DType::Primitive(vortex::array::dtype::PType::F64, _)) {
        let (left, right) = (float(&left)?, float(&right)?);
        return floating_binary(left, op, right, float_policy).map(Value::Float);
    }
    let (left, right) = (integer(&left)?, integer(&right)?);
    let result = integer_binary(left, op, right)?;
    if matches!(dtype, DType::Primitive(vortex::array::dtype::PType::U64, _)) {
        unsigned_result(result).map(Value::UInt)
    } else {
        signed_result(result).map(Value::Int)
    }
}

fn floating_binary(left: f64, op: BinaryOp, right: f64, float_policy: FloatPolicy) -> Result<f64> {
    if float_policy == FloatPolicy::Strict
        && matches!(op, BinaryOp::Divide | BinaryOp::Remainder)
        && right == 0.0
    {
        return Err(failed("division by zero"));
    }
    let result = match op {
        BinaryOp::Add => left + right,
        BinaryOp::Subtract => left - right,
        BinaryOp::Multiply => left * right,
        BinaryOp::Divide => left / right,
        BinaryOp::Remainder => left % right,
        _ => unreachable!("boolean operation handled above"),
    };
    if !float_policy.admits(result) {
        return Err(failed("nonfinite arithmetic result"));
    }
    Ok(shardloom_core::float_policy::canonicalize_f64_result(
        result,
    ))
}

fn integer_binary(left: i128, op: BinaryOp, right: i128) -> Result<i128> {
    match op {
        BinaryOp::Add => left.checked_add(right),
        BinaryOp::Subtract => left.checked_sub(right),
        BinaryOp::Multiply => left.checked_mul(right),
        BinaryOp::Divide => left.checked_div(right),
        BinaryOp::Remainder => left.checked_rem(right),
        _ => unreachable!("boolean operation handled above"),
    }
    .ok_or_else(|| failed("integer arithmetic overflow or division by zero"))
}

fn unsigned_result(value: i128) -> Result<u64> {
    u64::try_from(value).map_err(|_| failed("unsigned integer arithmetic overflow"))
}

pub(super) fn signed_binary(left: i64, op: BinaryOp, right: i64) -> Result<i64> {
    signed_result(integer_binary(i128::from(left), op, i128::from(right))?)
}

fn signed_result(value: i128) -> Result<i64> {
    i64::try_from(value).map_err(|_| failed("signed integer arithmetic overflow"))
}

fn boolean(left: Cell, op: BinaryOp, right: Cell) -> Result<Value<'static>> {
    use Cell::{Boolean, Null};
    Ok(match (op, left, right) {
        (BinaryOp::And, Boolean(false), _) | (BinaryOp::And, _, Boolean(false)) => {
            Value::Bool(false)
        }
        (BinaryOp::Or, Boolean(true), _) | (BinaryOp::Or, _, Boolean(true)) => Value::Bool(true),
        (_, Null, _) | (_, _, Null) => Value::Null,
        (BinaryOp::And, Boolean(a), Boolean(b)) => Value::Bool(a && b),
        (BinaryOp::Or, Boolean(a), Boolean(b)) => Value::Bool(a || b),
        _ => return Err(failed("boolean expression received a non-boolean value")),
    })
}

fn integer(value: &Cell) -> Result<i128> {
    match value {
        Cell::NegativeInteger(value) => Ok(i128::from(*value)),
        Cell::NonnegativeInteger(value) => Ok(i128::from(*value)),
        _ => Err(failed("numeric expression requires an integer")),
    }
}

pub(in crate::local_primitives) fn float(value: &Cell) -> Result<f64> {
    if let Cell::Float(bits) = value {
        return Ok(f64::from_bits(*bits));
    }
    let integer = integer(value)?;
    if !(-9_007_199_254_740_992..=9_007_199_254_740_992).contains(&integer) {
        return Err(failed(
            "mixed floating arithmetic or literal comparison requires an exactly representable integer",
        ));
    }
    #[allow(clippy::cast_precision_loss)] // Checked against the exact integer domain above.
    Ok(integer as f64)
}

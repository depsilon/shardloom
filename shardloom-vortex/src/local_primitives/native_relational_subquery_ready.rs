//! A completed inner relation, with scalar and predicate state kept distinct.

use super::{
    ArrayRef, Batch, DType, Kind, LocalSelection, NativeExecutionContext, Result, Results, Spec,
    Subquery,
};

#[cfg(feature = "vortex-write")]
#[path = "native_relational_subquery_spill.rs"]
pub(super) mod spill;

#[derive(Default)]
pub(in crate::local_primitives) struct Report {
    pub(in crate::local_primitives) stages: u64,
    pub(in crate::local_primitives) spilled_stages: u64,
    pub(in crate::local_primitives) input_rows: u64,
    pub(in crate::local_primitives) indexed_rows: u64,
    pub(in crate::local_primitives) probe_rows: u64,
    pub(in crate::local_primitives) candidate_rows: u64,
    pub(in crate::local_primitives) lookup_blocks: u64,
}

#[allow(clippy::large_enum_variant)] // One bounded state owner, without another heap allocation.
pub(in crate::local_primitives) enum Ready<'a> {
    Resident(Subquery<'a>),
    #[cfg(feature = "vortex-write")]
    Ordered(spill::Predicate<'a>),
}

impl<'a> Ready<'a> {
    pub(in crate::local_primitives) fn empty(
        spec: &'a Spec,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Subquery::new(spec, context.memory()).map(Self::Resident)
    }

    pub(in crate::local_primitives) fn build(
        spec: &'a Spec,
        fields: &[(String, DType)],
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        #[cfg(feature = "vortex-write")] state: Option<
            &'a crate::local_primitives::native_relational_spill::State,
        >,
        input: impl FnOnce(&mut dyn FnMut(ArrayRef) -> Result<()>) -> Result<()>,
    ) -> Result<Self> {
        #[cfg(feature = "vortex-write")]
        if let Some(state) = state
            && !matches!(spec.kind, Kind::Scalar { .. })
        {
            return spill::build(spec, fields, state, context, batch_rows, input)
                .map(Self::Ordered);
        }
        #[cfg(not(feature = "vortex-write"))]
        let _ = (fields, batch_rows);
        let mut resident = Subquery::new(spec, context.memory())?;
        input(&mut |array| resident.build(array, context))?;
        Ok(Self::Resident(resident))
    }

    pub(in crate::local_primitives) fn push_result(
        &mut self,
        values: &mut Results,
        left: &Batch,
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        match (self, values) {
            (Self::Resident(resident), Results::Predicate(values)) => {
                values.set(row, resident.result(left, row, None, context)?)?;
            }
            (Self::Resident(resident), Results::Scalar(values)) => {
                values.values[row] = resident.scalar_value(context)?;
            }
            #[cfg(feature = "vortex-write")]
            (Self::Ordered(ordered), Results::Predicate(values)) => {
                values.set(row, ordered.result(left, row, context)?)?;
            }
            #[cfg(feature = "vortex-write")]
            (Self::Ordered(_), Results::Scalar(_)) => {
                return Err(super::failed("ordered predicate cannot produce a scalar"));
            }
        }
        Ok(())
    }

    /// Transfer a complete resident predicate to row-local workers. Binding
    /// already paid for the declaration and every row remains owned once.
    pub(in crate::local_primitives) fn into_shared(
        self,
        spec: &std::sync::Arc<Spec>,
    ) -> Result<Subquery<'static>> {
        let resident = match self {
            Self::Resident(resident) => resident,
            #[cfg(feature = "vortex-write")]
            Self::Ordered(_) => return Err(super::failed("ordered membership cannot be shared")),
        };
        if !std::ptr::eq(
            std::ptr::from_ref(&*resident.spec),
            std::sync::Arc::as_ptr(spec),
        ) {
            return Err(super::failed(
                "membership declaration changed before sharing",
            ));
        }
        Ok(Subquery {
            spec: super::SharedRef::Shared(std::sync::Arc::clone(spec)),
            right: resident.right,
            matches: resident.matches,
            correlation: resident.correlation,
            nullable: resident.nullable,
            integer: resident.integer,
        })
    }

    pub(in crate::local_primitives) fn consume(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let spec = match &*self {
            Self::Resident(resident) => &*resident.spec,
            #[cfg(feature = "vortex-write")]
            Self::Ordered(ordered) => ordered.spec,
        };
        let selected = spec.selected_rows(&array, context)?;
        self.consume_selected(array, &selected, context, consume)
    }

    pub(in crate::local_primitives) fn consume_selected(
        &mut self,
        array: ArrayRef,
        selected: &LocalSelection,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let output = match self {
            Self::Resident(resident) => resident.evaluate_batch(array, selected, context)?,
            #[cfg(feature = "vortex-write")]
            Self::Ordered(ordered) => {
                let spec = ordered.spec;
                let left = Batch::new(array, &spec.left_keys, context)?;
                let mut values = Results::new(spec, left.array.len(), context)?;
                for row in selected.iter() {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    self.push_result(&mut values, &left, row, context)?;
                }
                values.finish(spec, &left.array, context)?
            }
        };
        consume(output)?;
        context.check_cancelled()
    }

    pub(in crate::local_primitives) fn finish(
        self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Report> {
        context.check_cancelled()?;
        match self {
            Self::Resident(_) => Ok(Report::default()),
            #[cfg(feature = "vortex-write")]
            Self::Ordered(ordered) => ordered.finish(context),
        }
    }
}

impl Subquery<'_> {
    /// The builder owns and validates every key before publication. During
    /// probing only the output selection and marker belong to each worker.
    pub(in crate::local_primitives) fn probe_batch(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let selected = self.spec.selected_rows(&array, context)?;
        self.evaluate_batch(array, &selected, context)
    }

    fn evaluate_batch(
        &self,
        array: ArrayRef,
        selected: &LocalSelection,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if let Kind::Scalar { column } = &self.spec.kind {
            return self.broadcast_scalar(column, &array, selected, context);
        }
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        let mut values = Results::new(&self.spec, left.array.len(), context)?;
        let Results::Predicate(output) = &mut values else {
            return Err(super::failed("membership requires a predicate marker"));
        };
        let key = if selected.is_empty() {
            None
        } else {
            self.bind_membership(&left, context)?
        };
        for row in selected.iter() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            output.set(row, self.result(&left, row, key.as_ref(), context)?)?;
        }
        values.finish(&self.spec, &left.array, context)
    }
}

//! Deliver a native provider batch in the declared field order. Projection,
//! sort, count and aggregate all use this same output mapping.

use super::{ArrayRef, NativeExecutionContext, Result, native};
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::{
    IntoArray,
    arrays::{ScalarFn, Struct, StructArray, scalar_fn::ScalarFnArrayExt as _},
    dtype::{DType, FieldNames, Nullability},
    validity::Validity,
};
use vortex::functions::select::Select;

fn map_fields(
    array: ArrayRef,
    mapping: &[(String, String)],
    memory: &LiveMemoryPool,
    session: &vortex::session::VortexSession,
) -> Result<ArrayRef> {
    // Bound output names are unique. Forward only a complete, ordered
    // physical struct or Vortex selection. A nullable parent also applies
    // validity to its fields. Aliases and repeated inputs need their own names.
    if let DType::Struct(fields, Nullability::NonNullable) = array.dtype()
        && (array.is::<Struct>()
            || array
                .as_opt::<ScalarFn>()
                .is_some_and(|view| view.scalar_fn().is::<Select>()))
        && fields.names().len() == mapping.len()
        && fields
            .names()
            .iter()
            .zip(mapping)
            .all(|(field, (source, output))| field.as_ref() == source.as_str() && source == output)
    {
        #[cfg(all(test, debug_assertions, unix))]
        native::native_relational_observation::record(|counts| {
            counts.provider_records_forwarded += 1;
        });
        return Ok(array);
    }
    #[cfg(all(test, debug_assertions, unix))]
    native::native_relational_observation::record(|counts| counts.provider_records_mapped += 1);
    let mut columns = native::native_capacity::ReservedVec::new(memory)?;
    columns.reserve(mapping.len())?;
    let mut projection = native::native_local_selection::FieldProjection::new(&array, session);
    for (source, _) in mapping {
        columns.values.push(projection.field(source)?);
    }
    let (columns, _ownership) = columns.into_parts();
    StructArray::try_new(
        mapping
            .iter()
            .map(|(_, name)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        array.len(),
        Validity::NonNullable,
    )
    .map(IntoArray::into_array)
    .map_err(native::vortex_error)
}

pub(super) fn emit(
    array: ArrayRef,
    mapping: &[(String, String)],
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let output = map_fields(array, mapping, context.memory(), context.native_session())?;
    if output.len() <= batch_rows {
        if !output.is_empty() {
            context.check_cancelled()?;
        }
        return consume(output);
    }
    for start in (0..output.len()).step_by(batch_rows) {
        context.check_cancelled()?;
        consume(
            output
                .slice(start..output.len().min(start + batch_rows))
                .map_err(native::vortex_error)?,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::array::arrays::PrimitiveArray;

    fn input(validity: Validity) -> ArrayRef {
        StructArray::new(
            FieldNames::from(["id", "n"]),
            vec![
                PrimitiveArray::from_iter([5_i64, 6]).into_array(),
                PrimitiveArray::from_iter([1_i64, 2]).into_array(),
            ],
            2,
            validity,
        )
        .into_array()
    }

    fn names(array: &ArrayRef) -> Vec<&str> {
        array
            .dtype()
            .as_struct_fields_opt()
            .unwrap()
            .names()
            .iter()
            .map(AsRef::as_ref)
            .collect()
    }

    #[test]
    fn projection_delivery_preserves_the_original_record_only_when_every_name_matches() {
        use vortex::VortexSessionDefault as _;
        let session = vortex::session::VortexSession::default();
        let mapping = [
            ("id".to_owned(), "id".to_owned()),
            ("n".to_owned(), "n".to_owned()),
        ];
        let source = input(Validity::NonNullable);
        let memory = LiveMemoryPool::new(4096).unwrap();
        let same = map_fields(source.clone(), &mapping, &memory, &session).unwrap();
        assert!(ArrayRef::ptr_eq(&same, &source));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let tiny = LiveMemoryPool::new(1).unwrap();
        assert!(map_fields(source.clone(), &mapping, &tiny, &session).is_ok());
        let reversed = [mapping[1].clone(), mapping[0].clone()];
        let aliases = [
            ("id".to_owned(), "x".to_owned()),
            ("id".to_owned(), "y".to_owned()),
        ];
        for (fields, wanted) in [
            (&reversed[..], vec!["n", "id"]),
            (&aliases[..], vec!["x", "y"]),
            (&mapping[..1], vec!["id"]),
        ] {
            assert!(map_fields(source.clone(), fields, &tiny, &session).is_err());
            let mapped = map_fields(source.clone(), fields, &memory, &session).unwrap();
            assert_eq!(names(&mapped), wanted);
            assert!(!ArrayRef::ptr_eq(&source, &mapped));
            for (column, alias) in fields {
                let before = native::logical_field_from_native_array(&source, column).unwrap();
                let after = native::logical_field_from_native_array(&mapped, alias).unwrap();
                assert!(ArrayRef::ptr_eq(&before, &after));
            }
        }
        let parent = input(Validity::from_iter([true, false]));
        let mapped = map_fields(parent.clone(), &mapping, &memory, &session).unwrap();
        assert!(!ArrayRef::ptr_eq(&mapped, &parent));
        assert_eq!(mapped.dtype().nullability(), Nullability::NonNullable);
        assert!(
            native::logical_field_from_native_array(&mapped, "id")
                .unwrap()
                .dtype()
                .is_nullable()
        );
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

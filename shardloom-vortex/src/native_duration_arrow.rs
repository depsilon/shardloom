//! Explicit duration translation through the existing Vortex Arrow plugin API.
//! The private dispatch marker retains Arrow's standard Duration physical type.

use super::duration::Duration;
use arrow_array::{Array, ArrayRef as ArrowArray, make_array};
#[cfg(any(feature = "vortex-write", test))]
use arrow_schema::Schema;
use arrow_schema::{DataType, Field, extension::EXTENSION_TYPE_NAME_KEY};
#[cfg(any(feature = "vortex-write", test))]
use std::borrow::Cow;
use std::sync::Arc;
use vortex::{
    array::{
        ArrayRef, ExecutionCtx, IntoArray,
        arrays::ExtensionArray,
        builtins::ArrayBuiltins as _,
        dtype::{DType, extension::ExtVTable},
    },
    arrow::{
        ArrowExport, ArrowExportOptions, ArrowExportVTable, ArrowImport, ArrowImportVTable,
        ArrowSession, ArrowSessionExt as _,
    },
    error::{VortexResult, vortex_ensure, vortex_err},
    session::{VortexSession, registry::Id},
};

#[derive(Debug)]
struct DurationArrow;

pub(super) fn register(session: &VortexSession) {
    session.arrow().register_importer(Arc::new(DurationArrow));
    session.arrow().register_exporter(Arc::new(DurationArrow));
}

pub(crate) fn annotate_node(mut field: Field) -> shardloom_core::Result<Field> {
    validate_field_metadata(&field)?;
    if matches!(field.data_type(), DataType::Duration(_)) {
        let mut metadata = field.metadata().clone();
        metadata.insert(
            EXTENSION_TYPE_NAME_KEY.to_owned(),
            "shardloom.duration.v1".to_owned(),
        );
        field = field.with_metadata(metadata);
    }
    Ok(field)
}

enum FieldFrame<'a> {
    Struct {
        orig: &'a Field,
        children: &'a [Arc<Field>],
        next: usize,
        built: Vec<Field>,
    },
    Wrapped {
        orig: &'a Field,
        wrap: fn(Arc<Field>) -> DataType,
    },
    FixedSizeList {
        orig: &'a Field,
        size: i32,
    },
}

struct PendingFieldFrames<'a>(Vec<FieldFrame<'a>>);

impl Drop for PendingFieldFrames<'_> {
    fn drop(&mut self) {
        while self.0.pop().is_some() {}
    }
}

fn finish_duration_field(orig: &Field, dtype: DataType) -> shardloom_core::Result<Field> {
    annotate_node(orig.clone().with_data_type(dtype))
}

/// Supply explicit provider dispatch metadata without touching input buffers.
/// Logical schema admission and its resource bounds belong to the caller;
/// preparation may preserve physical Null/dictionary fields that cannot be keys.
pub(crate) fn field(field: &Field) -> shardloom_core::Result<Field> {
    let mut pending = PendingFieldFrames(Vec::new());
    let mut current = field;
    loop {
        validate_field_metadata(current)?;
        let mut done = match current.data_type() {
            DataType::Struct(fields) => {
                if fields.is_empty() {
                    finish_duration_field(current, DataType::Struct(arrow_schema::Fields::empty()))?
                } else {
                    pending.0.push(FieldFrame::Struct {
                        orig: current,
                        children: fields.as_ref(),
                        next: 1,
                        built: Vec::with_capacity(fields.len()),
                    });
                    current = fields[0].as_ref();
                    continue;
                }
            }
            DataType::List(child) => {
                pending.0.push(FieldFrame::Wrapped {
                    orig: current,
                    wrap: DataType::List,
                });
                current = child.as_ref();
                continue;
            }
            DataType::LargeList(child) => {
                pending.0.push(FieldFrame::Wrapped {
                    orig: current,
                    wrap: DataType::LargeList,
                });
                current = child.as_ref();
                continue;
            }
            DataType::ListView(child) => {
                pending.0.push(FieldFrame::Wrapped {
                    orig: current,
                    wrap: DataType::ListView,
                });
                current = child.as_ref();
                continue;
            }
            DataType::LargeListView(child) => {
                pending.0.push(FieldFrame::Wrapped {
                    orig: current,
                    wrap: DataType::LargeListView,
                });
                current = child.as_ref();
                continue;
            }
            DataType::FixedSizeList(child, size) => {
                pending.0.push(FieldFrame::FixedSizeList {
                    orig: current,
                    size: *size,
                });
                current = child.as_ref();
                continue;
            }
            other => finish_duration_field(current, other.clone())?,
        };
        loop {
            let Some(frame) = pending.0.pop() else {
                return Ok(done);
            };
            match frame {
                FieldFrame::Struct {
                    orig,
                    children,
                    next,
                    mut built,
                } => {
                    built.push(done);
                    if next < children.len() {
                        pending.0.push(FieldFrame::Struct {
                            orig,
                            children,
                            next: next + 1,
                            built,
                        });
                        current = children[next].as_ref();
                        break;
                    }
                    done = finish_duration_field(orig, DataType::Struct(built.into()))?;
                }
                FieldFrame::Wrapped { orig, wrap } => {
                    done = finish_duration_field(orig, wrap(Arc::new(done)))?;
                }
                FieldFrame::FixedSizeList { orig, size } => {
                    done =
                        finish_duration_field(orig, DataType::FixedSizeList(Arc::new(done), size))?;
                }
            }
        }
    }
}

fn validate_field_metadata(field: &Field) -> shardloom_core::Result<()> {
    if !crate::native_payload_schema::arrow_field_metadata_admitted(field) {
        return Err(shardloom_core::ShardLoomError::InvalidOperation(
            "Arrow source extension metadata is not admitted; no fallback execution was attempted"
                .into(),
        ));
    }
    Ok(())
}

#[cfg(any(feature = "vortex-write", test))]
fn needs_annotation(field: &Field) -> shardloom_core::Result<bool> {
    let mut stack = vec![field];
    let mut needed = false;
    while let Some(current) = stack.pop() {
        validate_field_metadata(current)?;
        match current.data_type() {
            DataType::Struct(fields) => {
                for child in fields.iter().rev() {
                    stack.push(child.as_ref());
                }
            }
            DataType::List(child)
            | DataType::LargeList(child)
            | DataType::ListView(child)
            | DataType::LargeListView(child)
            | DataType::FixedSizeList(child, _) => stack.push(child.as_ref()),
            DataType::Duration(_) => {
                needed |= !current.metadata().contains_key(EXTENSION_TYPE_NAME_KEY);
            }
            _ => {}
        }
    }
    Ok(needed)
}

/// Reuse the authoritative schema when dispatch needs no metadata changes.
#[cfg(any(feature = "vortex-write", test))]
pub(crate) fn schema(schema: &Schema) -> shardloom_core::Result<Cow<'_, Schema>> {
    let mut needed = false;
    for field in schema.fields() {
        needed |= needs_annotation(field)?;
    }
    if !needed {
        return Ok(Cow::Borrowed(schema));
    }
    Ok(Cow::Owned(Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|f| field(f))
            .collect::<shardloom_core::Result<Vec<_>>>()?,
        schema.metadata().clone(),
    )))
}

impl ArrowImportVTable for DurationArrow {
    fn arrow_ext_id(&self) -> Id {
        Duration.id()
    }

    fn from_arrow_field(&self, field: &Field, _: &ArrowSession) -> VortexResult<Option<DType>> {
        let Some(dtype) = crate::temporal_arrow::dtype(field.data_type()) else {
            return Err(vortex_err!("invalid Arrow duration metadata"));
        };
        vortex_ensure!(
            matches!(
                dtype.kind(),
                shardloom_core::temporal::TemporalKind::Duration(_)
            ),
            "duration extension marker requires Arrow Duration storage"
        );
        Ok(Some(
            super::vortex_dtype(&dtype, field.is_nullable().into())
                .map_err(|e| vortex_err!("{e}"))?,
        ))
    }

    fn from_arrow_array(
        &self,
        array: ArrowArray,
        field: &Field,
        dtype: &DType,
        session: &ArrowSession,
    ) -> VortexResult<ArrowImport> {
        vortex_ensure!(
            array.data_type() == field.data_type(),
            "Arrow duration storage metadata mismatch"
        );
        let DType::Extension(extension) = dtype else {
            return Err(vortex_err!("duration requires an extension dtype"));
        };
        vortex_ensure!(
            extension.metadata_opt::<Duration>().is_some()
                && super::temporal_dtype(dtype)
                    .as_ref()
                    .map(crate::temporal_arrow::data_type)
                    .as_ref()
                    == Some(field.data_type()),
            "duration requires matching typed unit metadata"
        );
        let storage = make_array(
            array
                .to_data()
                .into_builder()
                .data_type(DataType::Int64)
                .build()?,
        );
        let storage = session.from_arrow_array(storage, field.is_nullable())?;
        Ok(ArrowImport::Imported(
            ExtensionArray::new(extension.clone(), storage).into_array(),
        ))
    }
}

impl ArrowExportVTable for DurationArrow {
    fn arrow_ext_id(&self) -> Id {
        Duration.id()
    }
    fn vortex_id(&self) -> Id {
        Duration.id()
    }

    fn to_arrow_field(
        &self,
        name: &str,
        dtype: &DType,
        _: &ArrowSession,
    ) -> VortexResult<Option<Field>> {
        let Some(temporal) = super::temporal_dtype(dtype) else {
            return Ok(None);
        };
        if !matches!(
            temporal.kind(),
            shardloom_core::temporal::TemporalKind::Duration(_)
        ) {
            return Ok(None);
        }
        Ok(Some(
            field(&Field::new(
                name,
                crate::temporal_arrow::data_type(&temporal),
                dtype.is_nullable(),
            ))
            .map_err(|error| vortex_err!("{error}"))?,
        ))
    }

    fn execute_arrow(
        &self,
        array: ArrayRef,
        target: &Field,
        options: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrowExport> {
        let Some(temporal) = super::temporal_dtype(array.dtype()) else {
            return Err(vortex_err!(
                "duration export requires typed temporal metadata"
            ));
        };
        vortex_ensure!(
            matches!(
                temporal.kind(),
                shardloom_core::temporal::TemporalKind::Duration(_)
            ) && crate::temporal_arrow::data_type(&temporal) == *target.data_type(),
            "duration export metadata mismatch"
        );
        let primitive = Field::new(target.name(), DataType::Int64, target.is_nullable());
        let storage = array.cast(DType::Primitive(
            vortex::array::dtype::PType::I64,
            array.dtype().nullability(),
        ))?;
        let result = ArrowSession::default().exporter(options).execute_arrow(
            storage,
            Some(&primitive),
            ctx,
        )?;
        let result = make_array(
            result
                .to_data()
                .into_builder()
                .data_type(target.data_type().clone())
                .build()?,
        );
        Ok(ArrowExport::Exported(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        ListArray, RecordBatch, builder::make_builder, types::DurationNanosecondType,
    };
    use arrow_schema::TimeUnit;
    use vortex::{
        VortexSessionDefault as _,
        array::{
            VortexSessionExecute as _,
            arrays::{Struct, struct_::StructArrayExt as _},
        },
    };

    #[test]
    fn temporal_duration_arrow_translation_preserves_full_ticks_nulls_slices_and_empty() {
        let session = VortexSession::default();
        super::super::register(&session);
        let mut ctx = session.create_execution_ctx();
        for unit in [
            TimeUnit::Second,
            TimeUnit::Millisecond,
            TimeUnit::Microsecond,
            TimeUnit::Nanosecond,
        ] {
            let dtype = DataType::Duration(unit);
            let mut builder = make_builder(&dtype, 5);
            for value in [Some(99), None, Some(i64::MIN), Some(-1), Some(i64::MAX)] {
                crate::temporal_arrow::append(builder.as_mut(), &dtype, value).unwrap();
            }
            let source = builder.finish();
            for source in [source.slice(1, 4), source.slice(0, 0)] {
                let plain = Arc::new(Schema::new(vec![Field::new(
                    "elapsed",
                    dtype.clone(),
                    true,
                )]));
                let tagged = schema(&plain).unwrap();
                let batch = RecordBatch::try_new(Arc::clone(&plain), vec![source.clone()]).unwrap();
                let native = session
                    .arrow()
                    .from_arrow_record_batch(batch, &tagged)
                    .unwrap();
                let column = native.as_::<Struct>().unmasked_field(0).clone();
                let logical = super::super::temporal_dtype(column.dtype()).unwrap();
                assert_eq!(crate::temporal_arrow::data_type(&logical), dtype);
                let exported = session
                    .arrow()
                    .execute_arrow(column, Some(tagged.field(0)), &mut ctx)
                    .unwrap();
                assert_eq!(exported.to_data(), source.to_data());
            }
        }
    }

    #[test]
    fn temporal_duration_arrow_dispatch_reaches_nullable_nested_children() {
        let session = VortexSession::default();
        super::super::register(&session);
        let source = Arc::new(
            ListArray::from_iter_primitive::<DurationNanosecondType, _, _>([
                Some(vec![Some(i64::MIN), None, Some(i64::MAX)]),
                None,
                Some(vec![]),
            ]),
        ) as ArrowArray;
        let plain = Arc::new(Schema::new(vec![Field::new(
            "values",
            source.data_type().clone(),
            true,
        )]));
        let tagged = schema(&plain).unwrap();
        let batch = RecordBatch::try_new(Arc::clone(&plain), vec![source.clone()]).unwrap();
        let native = session
            .arrow()
            .from_arrow_record_batch(batch, &tagged)
            .unwrap();
        let column = native.as_::<Struct>().unmasked_field(0).clone();
        let DType::List(child, _) = column.dtype() else {
            panic!("native list missing")
        };
        assert_eq!(
            super::super::temporal_dtype(child).unwrap().as_str(),
            "duration(ns)"
        );
        let exported = session
            .arrow()
            .execute_arrow(
                column,
                Some(tagged.field(0)),
                &mut session.create_execution_ctx(),
            )
            .unwrap();
        let output = exported.as_any().downcast_ref::<ListArray>().unwrap();
        let input = source.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(output.offsets(), input.offsets());
        assert_eq!(output.nulls(), input.nulls());
        assert_eq!(output.values().to_data(), input.values().to_data());
    }

    #[test]
    fn temporal_duration_arrow_rejects_foreign_or_inconsistent_extension_markers() {
        use std::collections::HashMap;
        for (dtype, marker) in [
            (DataType::Duration(TimeUnit::Second), "unknown.duration"),
            (DataType::Int64, "shardloom.duration.v1"),
        ] {
            let field = Field::new("x", dtype, true).with_metadata(HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.into(),
                marker.into(),
            )]));
            assert!(schema(&Schema::new(vec![field])).is_err());
        }
    }

    #[test]
    fn temporal_duration_dispatch_preserves_preparation_dictionary_and_null_fields() {
        let plain = Schema::new(vec![
            Field::new("empty", DataType::Null, true),
            Field::new(
                "domain",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]);
        assert_eq!(schema(&plain).unwrap().as_ref(), &plain);
        // Metadata validation still reaches nested fields before annotation.
        let foreign = Field::new("span", DataType::Duration(TimeUnit::Second), true).with_metadata(
            std::collections::HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.into(),
                "unknown.duration".into(),
            )]),
        );
        let nested = Schema::new(vec![Field::new(
            "values",
            DataType::List(Arc::new(foreign)),
            true,
        )]);
        assert!(schema(&nested).is_err());
    }

    #[test]
    fn temporal_duration_dispatch_reuses_unchanged_schema_storage() {
        use std::collections::HashMap;

        let annotated = field(&Field::new(
            "elapsed",
            DataType::Duration(TimeUnit::Nanosecond),
            true,
        ))
        .unwrap();
        let plain = Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::UInt64, false),
                Field::new("empty", DataType::Null, true),
                Field::new(
                    "domain",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                ),
                Field::new(
                    "nested",
                    DataType::List(Arc::new(Field::new(
                        "item",
                        DataType::Struct(vec![annotated].into()),
                        true,
                    ))),
                    true,
                ),
            ],
            HashMap::from([("dataset".into(), "unchanged schema".into())]),
        );
        let translated = schema(&plain).unwrap();
        assert!(std::ptr::eq(
            translated.fields().as_ptr(),
            plain.fields().as_ptr()
        ));
        assert!(std::ptr::eq(translated.metadata(), plain.metadata()));
        assert_eq!(translated.fields(), plain.fields());
    }

    #[test]
    fn temporal_duration_dispatch_validates_later_metadata_when_annotation_is_needed() {
        use std::collections::HashMap;

        let missing = Field::new("elapsed", DataType::Duration(TimeUnit::Second), true);
        let foreign =
            Field::new("foreign", DataType::Int64, true).with_metadata(HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.into(),
                "unknown.extension".into(),
            )]));
        for fields in [
            vec![missing.clone(), foreign.clone()],
            vec![Field::new(
                "nested",
                DataType::Struct(vec![missing, foreign].into()),
                true,
            )],
        ] {
            let error = schema(&Schema::new(fields)).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("extension metadata is not admitted")
            );
        }
    }
}

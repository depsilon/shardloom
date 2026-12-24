// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom. See README.shardloom.md for the local changes.

//! Execution of Vortex arrays into Arrow arrays.
//!
//! [`ExecuteArrowExt`] is the entry point for every export of a Vortex array to Arrow. Most targets
//! go to the canonical export, which maps the array to the Arrow type of the target. Only a target
//! with an Arrow extension name goes to the export plugins of the [`ArrowSession`] first. Each
//! submodule exports one family of Arrow types.
//!
//! [`ArrowSession`]: crate::ArrowSession

pub mod bool;
mod byte;
pub mod byte_view;
mod decimal;
mod dictionary;
mod fixed_size_binary;
mod fixed_size_list;
mod list;
mod list_view;
mod map;
pub mod null;
pub mod primitive;
mod run_end;
mod struct_;
mod temporal;
mod validity;

use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_array::types::*;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::FieldRef;
use tracing::debug;
use tracing::trace;
use vortex_array::ArrayRef;
use vortex_array::ExecutionCtx;
use vortex_array::IntoArray;
use vortex_array::arrays::List;
use vortex_array::arrays::VarBin;
use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::varbin::VarBinArraySlotsExt;
use vortex_array::dtype::DType;
use vortex_array::dtype::PType;
use vortex_array::dtype::extension::ExtDTypeRef;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure;
use vortex_error::vortex_ensure_eq;
use vortex_expr::ArrayExprExt;
use vortex_expr::root;
use vortex_functions::expr::ext_storage;
use vortex_session::registry::Id;

use crate::ArrowExport;
use crate::ArrowExportOptions;
use crate::executor::bool::to_arrow_bool;
use crate::executor::byte::to_arrow_byte_array;
use crate::executor::byte_view::to_arrow_byte_view;
use crate::executor::decimal::to_arrow_decimal;
use crate::executor::dictionary::DictExportFrame;
use crate::executor::dictionary::start_arrow_dictionary;
use crate::executor::dictionary::step_arrow_dictionary;
use crate::executor::fixed_size_list::FixedSizeListExportFrame;
use crate::executor::fixed_size_list::finish_arrow_fixed_list;
use crate::executor::fixed_size_list::start_arrow_fixed_list;
use crate::executor::list::ListExportFrame;
use crate::executor::list::finish_arrow_list;
use crate::executor::list::start_arrow_list;
use crate::executor::list_view::ListViewExportFrame;
use crate::executor::list_view::finish_arrow_list_view;
use crate::executor::list_view::start_arrow_list_view;
use crate::executor::map::MapExportFrame;
use crate::executor::map::finish_arrow_map;
use crate::executor::map::start_arrow_map;
use crate::executor::fixed_size_binary::to_arrow_fixed_size_binary;
use crate::executor::null::to_arrow_null;
use crate::executor::primitive::to_arrow_primitive;
use crate::executor::run_end::RunEndExportFrame;
use crate::executor::run_end::start_arrow_run_end;
use crate::executor::run_end::step_arrow_run_end;
use crate::executor::struct_::StructExportFrame;
use crate::executor::struct_::start_arrow_struct;
use crate::executor::struct_::step_arrow_struct;
use crate::executor::temporal::to_arrow_date;
use crate::executor::temporal::to_arrow_duration;
use crate::executor::temporal::to_arrow_time;
use crate::executor::temporal::to_arrow_timestamp;
use crate::session::ArrowSessionExt;
#[path = "../variant_chunks.rs"]
mod variant_chunks;

/// Execution of a Vortex array into an Arrow array, for every type that implements [`IntoArray`].
///
/// An export uses the [`ArrowSession`] of its [`ExecutionCtx`] for every decision: the export
/// plugins, the checks of the target, and the Arrow types of nested arrays. It takes no other
/// session, so one export can never mix the plugins of two sessions.
///
/// ```
/// # use arrow_array::Array;
/// # use vortex_array::IntoArray;
/// # use vortex_array::VortexSessionExecute;
/// # use vortex_array::arrays::VarBinViewArray;
/// use vortex_arrow::ExecuteArrowExt;
/// # use vortex_session::VortexSession;
///
/// let session = VortexSession::empty();
/// let array = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
/// let arrow = array.execute_arrow(None, &mut session.create_execution_ctx())?;
/// assert_eq!(arrow.len(), 2);
/// # Ok::<(), vortex_error::VortexError>(())
/// ```
///
/// [`ArrowSession`]: crate::ArrowSession
pub trait ExecuteArrowExt: IntoArray + Sized {
    /// Execute this array into an Arrow array of the type of `target`, with the default
    /// [`ArrowExportOptions`].
    ///
    /// A `target` with an Arrow extension name goes to the plugins registered for that name, in
    /// registration order. If none of them accepts the array, but the name is the Vortex ID of the
    /// array, the array exports as its storage (see [`ArrowSession`]).
    ///
    /// Without a `target`, the array exports to the field from
    /// [`ArrowSession::default_arrow_export_field`], so it fails for the same types.
    ///
    /// [`ArrowSession`]: crate::ArrowSession
    /// [`ArrowSession::default_arrow_export_field`]: crate::ArrowSession::default_arrow_export_field
    fn execute_arrow(
        self,
        target: Option<&Field>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrowArrayRef> {
        self.execute_arrow_with_options(target, &ArrowExportOptions::default(), ctx)
    }

    /// Execute this array into an Arrow array with `options`, which reach every nested array and
    /// every export plugin.
    ///
    /// Otherwise, this behaves like [`execute_arrow`](Self::execute_arrow).
    ///
    /// ```
    /// # use arrow_array::Array;
    /// # use vortex_array::IntoArray;
    /// # use vortex_array::VortexSessionExecute;
    /// # use vortex_array::arrays::VarBinViewArray;
    /// # use vortex_arrow::ArrowExportOptions;
    /// # use vortex_arrow::CompactBuffers;
    /// use vortex_arrow::ExecuteArrowExt;
    /// # use vortex_session::VortexSession;
    ///
    /// let session = VortexSession::empty();
    /// let array = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
    /// let options = ArrowExportOptions::default().with(CompactBuffers(false));
    /// let arrow =
    ///     array.execute_arrow_with_options(None, &options, &mut session.create_execution_ctx())?;
    /// assert_eq!(arrow.len(), 2);
    /// # Ok::<(), vortex_error::VortexError>(())
    /// ```
    fn execute_arrow_with_options(
        self,
        target: Option<&Field>,
        options: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrowArrayRef> {
        run_export(self.into_array(), target, options, ctx)
    }
}

impl<T: IntoArray> ExecuteArrowExt for T {}

/// Export `array` to `target`, or to the default field of its dtype if there is no target.
fn start_arrow_array(
    array: ArrayRef,
    target: Option<&Field>,
    options: &ArrowExportOptions,
    stack: &mut Vec<ExportFrame>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ExportStep> {
    // NOTE(aduffy): this looks strange, but we do this to keep target_field as &Field so
    //  we can avoid cloning target when it is provided. It contains a HashMap internally that
    //  can be expensive to copy.
    let arrow_field;
    let target_field = match target {
        Some(field) => field,
        None => {
            arrow_field = ctx
                .session()
                .arrow()
                .default_arrow_export_field(array.dtype())?;
            &arrow_field
        }
    };

    if let Some(target) = target
        && let Some(ext_dtype) = array.dtype().as_extension_opt()
    {
        ensure_field_keeps_extension(ext_dtype, target, ctx)?;
    }

    if let DataType::Dictionary(codes, values) = target_field.data_type() {
        let values_field = target_field.clone().with_data_type(values.as_ref().clone());
        stack.push(ExportFrame::AssertLen(array.len()));
        return start_arrow_dictionary(array, codes, &values_field, ctx);
    }

    if let Some(arrow) = variant_chunks::export(options, &array, target_field, ctx)? {
        return Ok(ExportStep::Done(arrow));
    }

    if let Some(arrow_ext_name) = target_field.extension_type_name() {
        return execute_arrow_extension(array, arrow_ext_name, target_field, options, stack, ctx);
    }

    start_execute_arrow_naive(array, target.map(Field::data_type), options, stack, ctx)
}

/// Export `array` to `target`, whose Arrow extension name is `arrow_ext_name`, through the first
/// export plugin that accepts it, or as its storage if `arrow_ext_name` is its Vortex ID.
#[expect(clippy::disallowed_methods, reason = "interning a dynamic id")]
fn execute_arrow_extension(
    array: ArrayRef,
    arrow_ext_name: &str,
    target: &Field,
    options: &ArrowExportOptions,
    stack: &mut Vec<ExportFrame>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ExportStep> {
    let arrow_ext_id = Id::new(arrow_ext_name);
    let exporters = ctx.session().arrow().exporters(&arrow_ext_id);

    // There can be multiple plugins that report support for a particular extension type. We try
    // them in order until one of them reports a successful conversion.
    let len = array.len();
    let mut current = array;

    for plugin in exporters.iter() {
        trace!(
            plugin = ?plugin,
            extension_name = arrow_ext_name,
            "probing plugin for converting Arrow array"
        );

        match plugin.execute_arrow(current, target, options, ctx)? {
            ArrowExport::Exported(arrow) => {
                vortex_ensure_eq!(
                    arrow.len(),
                    len,
                    "Arrow array length does not match Vortex array length after conversion to {:?}",
                    arrow
                );
                return Ok(ExportStep::Done(arrow));
            }
            ArrowExport::Unsupported(array) => current = array,
        }
    }

    // The extension name can be an alias, which the dtype registry resolves to the Vortex ID of its
    // type, so the array can match either of them.
    let named_vortex_id = ctx.session().arrow().known_vortex_id(&arrow_ext_id);

    if let Some(ext_dtype) = current
        .dtype()
        .as_extension_opt()
        .filter(|ext_dtype| {
            ext_dtype.id() == arrow_ext_id || Some(ext_dtype.id()) == named_vortex_id
        })
        .cloned()
    {
        return execute_arrow_ext_storage(current, &ext_dtype, target, options, stack, ctx);
    }

    // An extension array of another type must not export to a field that names this Vortex ID. A
    // plain array can, because a plugin such as `Vector` exports its storage to the same field that
    // it received.
    if let (Some(ext_dtype), Some(named_vortex_id)) =
        (current.dtype().as_extension_opt(), named_vortex_id)
    {
        vortex_bail!(
            "Arrow field {:?} names the extension type {named_vortex_id}, so the array must have that type, got {ext_dtype}",
            target.name()
        );
    }

    debug!(
        extension_id = arrow_ext_name,
        data_type = ?target.data_type(),
        "unsupported Arrow extension type encountered, falling back to naive execution"
    );

    // No plugin accepted the array and the name is not its Vortex ID, so only the Arrow type can
    // still describe an extension array.
    if let Some(ext_dtype) = current.dtype().as_extension_opt() {
        ensure_data_type_keeps_extension(ext_dtype, target.data_type(), ctx)?;
    }

    start_execute_arrow_naive(current, Some(target.data_type()), options, stack, ctx)
}

/// Checks that exporting an array of the extension type `ext_dtype` to `target` keeps the type.
///
/// An extension array is unwrapped to its storage only on request: the caller applies
/// [`ext_storage`] or names the Vortex ID of the type in `target`, which then records the type.
/// A target without an extension name keeps the type only if its Arrow type imports as it, such
/// as an Arrow timestamp for a [`Timestamp`](vortex_temporal::datetime::Timestamp). A
/// dictionary or run-end target keeps it if its values do.
fn ensure_field_keeps_extension(
    ext_dtype: &ExtDTypeRef,
    target: &Field,
    ctx: &ExecutionCtx,
) -> VortexResult<()> {
    match target.data_type() {
        DataType::Dictionary(_, values) => ensure_field_keeps_extension(
            ext_dtype,
            &target.clone().with_data_type(values.as_ref().clone()),
            ctx,
        ),
        DataType::RunEndEncoded(_, values) => ensure_field_keeps_extension(ext_dtype, values, ctx),
        // The plugins and the Vortex ID export check a target that names an extension type.
        _ if target.extension_type_name().is_some() => Ok(()),
        data_type => ensure_data_type_keeps_extension(ext_dtype, data_type, ctx),
    }
}

/// Checks that `data_type` imports as `ext_dtype`, so that an export to it keeps the type.
fn ensure_data_type_keeps_extension(
    ext_dtype: &ExtDTypeRef,
    data_type: &DataType,
    ctx: &ExecutionCtx,
) -> VortexResult<()> {
    let target_dtype = ctx
        .session()
        .arrow()
        .from_arrow_datatype(data_type, ext_dtype.nullability())?;

    vortex_ensure!(
        target_dtype
            .as_extension_opt()
            .is_some_and(|target| target.eq_ignore_nullability(ext_dtype)),
        "Cannot export {ext_dtype} to Arrow type {data_type}, which does not describe it. Export to the field from ArrowSession::to_arrow_field to keep the type, or apply ext_storage to export the storage."
    );
    Ok(())
}

/// Export `array`, whose type is `ext_dtype`, to `target`, whose extension name is the Vortex ID of
/// `ext_dtype`. [`ArrowSession`](crate::ArrowSession) describes the checks on `target`.
fn execute_arrow_ext_storage(
    array: ArrayRef,
    ext_dtype: &ExtDTypeRef,
    target: &Field,
    options: &ArrowExportOptions,
    stack: &mut Vec<ExportFrame>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ExportStep> {
    ctx.session()
        .arrow()
        .ensure_ext_storage_metadata(ext_dtype, target)?;

    let target_dtype = ctx
        .session()
        .arrow()
        .from_arrow_datatype(target.data_type(), ext_dtype.nullability())?;

    // If the Arrow type of the target imports as the extension type itself, such as an Arrow
    // timestamp, export the array to it. The executor of that Arrow type then checks the parameters
    // of the type, such as the time unit of a timestamp.
    if target_dtype.eq_ignore_nullability(array.dtype()) {
        return start_execute_arrow_naive(array, Some(target.data_type()), options, stack, ctx);
    }

    vortex_ensure!(
        eq_storage_layout(&target_dtype, ext_dtype.storage_dtype()),
        "Arrow field {:?} must have an Arrow type that imports as the storage of {ext_dtype}, got {}",
        target.name(),
        target.data_type()
    );

    let storage = array.apply(&ext_storage(root()))?;
    start_execute_arrow_naive(storage, Some(target.data_type()), options, stack, ctx)
}

/// Returns whether `lhs` and `rhs` have the same storage layout, which means that they are equal,
/// ignoring nullability, after every nested extension type is replaced by its storage type. The
/// types at the top level are compared as they are.
///
/// A nested field of an explicit target can import as storage, for example when it names an
/// unregistered Vortex ID or a plugin imports less than it exported, so export compares its
/// inferred type with the storage layout. Each nested field is checked when it is exported, and
/// one without extension metadata must have an Arrow type that imports as its extension type.
fn eq_storage_layout(lhs: &DType, rhs: &DType) -> bool {
    match (lhs, rhs) {
        (DType::List(lhs, _), DType::List(rhs, _)) => eq_nested_storage_layout(lhs, rhs),
        (DType::FixedSizeList(lhs, lhs_size, _), DType::FixedSizeList(rhs, rhs_size, _)) => {
            lhs_size == rhs_size && eq_nested_storage_layout(lhs, rhs)
        }
        (DType::Map(lhs, _), DType::Map(rhs, _)) => {
            lhs.keys_sorted() == rhs.keys_sorted()
                && eq_nested_storage_layout(&lhs.key_dtype(), &rhs.key_dtype())
                && eq_nested_storage_layout(&lhs.value_dtype(), &rhs.value_dtype())
        }
        (DType::Struct(lhs, _), DType::Struct(rhs, _)) => {
            lhs.names() == rhs.names()
                && lhs
                    .fields()
                    .zip(rhs.fields())
                    .all(|(lhs, rhs)| eq_nested_storage_layout(&lhs, &rhs))
        }
        _ => lhs.eq_ignore_nullability(rhs),
    }
}

/// [`eq_storage_layout`] for two nested types, which replaces their own extension types by their
/// storage types too.
fn eq_nested_storage_layout(lhs: &DType, rhs: &DType) -> bool {
    eq_storage_layout(innermost_storage_dtype(lhs), innermost_storage_dtype(rhs))
}

/// Returns `dtype` without its extension types, which can wrap each other.
fn innermost_storage_dtype(mut dtype: &DType) -> &DType {
    while let Some(ext_dtype) = dtype.as_extension_opt() {
        dtype = ext_dtype.storage_dtype();
    }

    dtype
}

pub(crate) enum ExportTask {
    WithField {
        array: ArrayRef,
        target: Option<Field>,
    },
    Naive {
        array: ArrayRef,
        data_type: Option<DataType>,
    },
}

enum ExportFrame {
    AssertLen(usize),
    RunEndType(DataType),
    Struct(StructExportFrame),
    List32(ListExportFrame<i32>),
    List64(ListExportFrame<i64>),
    ListView32(ListViewExportFrame<i32>),
    ListView64(ListViewExportFrame<i64>),
    FixedSizeList(FixedSizeListExportFrame),
    Map(MapExportFrame),
    Dict(DictExportFrame),
    RunEnd(RunEndExportFrame),
}

impl From<StructExportFrame> for ExportFrame {
    fn from(frame: StructExportFrame) -> Self {
        Self::Struct(frame)
    }
}

impl From<ListExportFrame<i32>> for ExportFrame {
    fn from(frame: ListExportFrame<i32>) -> Self {
        Self::List32(frame)
    }
}

impl From<ListExportFrame<i64>> for ExportFrame {
    fn from(frame: ListExportFrame<i64>) -> Self {
        Self::List64(frame)
    }
}

impl From<ListViewExportFrame<i32>> for ExportFrame {
    fn from(frame: ListViewExportFrame<i32>) -> Self {
        Self::ListView32(frame)
    }
}

impl From<ListViewExportFrame<i64>> for ExportFrame {
    fn from(frame: ListViewExportFrame<i64>) -> Self {
        Self::ListView64(frame)
    }
}

impl From<FixedSizeListExportFrame> for ExportFrame {
    fn from(frame: FixedSizeListExportFrame) -> Self {
        Self::FixedSizeList(frame)
    }
}

impl From<MapExportFrame> for ExportFrame {
    fn from(frame: MapExportFrame) -> Self {
        Self::Map(frame)
    }
}

impl From<DictExportFrame> for ExportFrame {
    fn from(frame: DictExportFrame) -> Self {
        Self::Dict(frame)
    }
}

impl From<RunEndExportFrame> for ExportFrame {
    fn from(frame: RunEndExportFrame) -> Self {
        Self::RunEnd(frame)
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "short-lived iterator step; stacked frames live in Vec"
)]
enum ExportStep {
    Done(ArrowArrayRef),
    Descend {
        frame: ExportFrame,
        task: ExportTask,
    },
}

/// Drive Arrow export iteratively with an explicit frame stack so arbitrarily deep nested arrays
/// execute without overflowing the call stack.
fn run_export(
    array: ArrayRef,
    target: Option<&Field>,
    options: &ArrowExportOptions,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrowArrayRef> {
    let mut stack = Vec::new();
    let mut step = start_arrow_array(array, target, options, &mut stack, ctx);
    loop {
        step = match step {
            Ok(ExportStep::Descend { frame, task }) => {
                stack.push(frame);
                match task {
                    ExportTask::WithField { array, target } => {
                        start_arrow_array(array, target.as_ref(), options, &mut stack, ctx)
                    }
                    ExportTask::Naive { array, data_type } => start_execute_arrow_naive(
                        array,
                        data_type.as_ref(),
                        options,
                        &mut stack,
                        ctx,
                    ),
                }
            }
            Ok(ExportStep::Done(arrow)) => match stack.pop() {
                Some(frame) => advance_export_frame(frame, arrow, ctx),
                None => return Ok(arrow),
            },
            Err(error) => {
                // An unused dictionary value may be outside the requested
                // target range. Discard only its conversion frames and try
                // the referenced rows, preserving the outer export stack.
                let Some((rows, codes_type)) = std::iter::from_fn(|| stack.pop()).find_map(|frame| {
                    if let ExportFrame::Dict(DictExportFrame::Values { rows, codes, .. }) = frame {
                        Some((rows, codes.data_type().clone()))
                    } else {
                        None
                    }
                }) else {
                    return Err(error);
                };
                rows.decode(codes_type, ctx)
            }
        };
    }
}

fn advance_export_frame(
    frame: ExportFrame,
    completed: ArrowArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ExportStep> {
    match frame {
        ExportFrame::AssertLen(len) => {
            vortex_ensure_eq!(
                completed.len(),
                len,
                "Arrow array length does not match Vortex array length after conversion to {:?}",
                completed
            );
            Ok(ExportStep::Done(completed))
        }
        ExportFrame::RunEndType(data_type) => {
            // Arrow synthesizes values metadata in its run constructors.
            // Restore the requested values field after validating the runs.
            let data = completed
                .to_data()
                .into_builder()
                .data_type(data_type)
                .build()?;
            Ok(ExportStep::Done(arrow_array::make_array(data)))
        }
        ExportFrame::Struct(struct_frame) => step_arrow_struct(struct_frame, completed, ctx),
        ExportFrame::List32(list_frame) => {
            finish_arrow_list::<i32>(list_frame, completed).map(ExportStep::Done)
        }
        ExportFrame::List64(list_frame) => {
            finish_arrow_list::<i64>(list_frame, completed).map(ExportStep::Done)
        }
        ExportFrame::ListView32(list_frame) => {
            finish_arrow_list_view::<i32>(list_frame, completed, ctx).map(ExportStep::Done)
        }
        ExportFrame::ListView64(list_frame) => {
            finish_arrow_list_view::<i64>(list_frame, completed, ctx).map(ExportStep::Done)
        }
        ExportFrame::FixedSizeList(fsl_frame) => {
            finish_arrow_fixed_list(fsl_frame, completed).map(ExportStep::Done)
        }
        ExportFrame::Map(map_frame) => finish_arrow_map(map_frame, completed).map(ExportStep::Done),
        ExportFrame::Dict(dict_frame) => step_arrow_dictionary(dict_frame, completed),
        ExportFrame::RunEnd(run_end_frame) => step_arrow_run_end(run_end_frame, completed),
    }
}

fn start_execute_arrow_naive(
    array: ArrayRef,
    data_type: Option<&DataType>,
    options: &ArrowExportOptions,
    stack: &mut Vec<ExportFrame>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ExportStep> {
    let len = array.len();
    let resolved_type: DataType = match data_type {
        Some(dt) => dt.clone(),
        None => infer_nearest_arrow_type(&array, ctx)?,
    };

    stack.push(ExportFrame::AssertLen(len));

    match &resolved_type {
        DataType::List(elements_field) => start_arrow_list::<i32>(array, elements_field, ctx),
        DataType::LargeList(elements_field) => start_arrow_list::<i64>(array, elements_field, ctx),
        DataType::FixedSizeList(elements_field, list_size) => {
            start_arrow_fixed_list(array, *list_size, elements_field, ctx)
        }
        DataType::ListView(elements_field) => {
            start_arrow_list_view::<i32>(array, elements_field, ctx)
        }
        DataType::LargeListView(elements_field) => {
            start_arrow_list_view::<i64>(array, elements_field, ctx)
        }
        DataType::Struct(fields) => {
            let fields = data_type.map(|_| fields);
            start_arrow_struct(array, fields, ctx)
        }
        DataType::Dictionary(codes_type, values_type) => {
            let field = Field::new(
                "",
                values_type.as_ref().clone(),
                array.dtype().is_nullable(),
            );
            start_arrow_dictionary(array, codes_type, &field, ctx)
        }
        DataType::RunEndEncoded(ends_type, values_type) => {
            stack.push(ExportFrame::RunEndType(resolved_type.clone()));
            start_arrow_run_end(array, ends_type.data_type(), values_type, ctx)
        }
        DataType::Map(entries_field, keys_sorted) => {
            start_arrow_map(array, entries_field, *keys_sorted, stack, ctx)
        }
        _ => execute_arrow_leaf(array, &resolved_type, options, ctx).map(ExportStep::Done),
    }
}

fn execute_arrow_leaf(
    array: ArrayRef,
    resolved_type: &DataType,
    options: &ArrowExportOptions,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrowArrayRef> {
    match resolved_type {
        DataType::Null => to_arrow_null(array, ctx),
        DataType::Boolean => to_arrow_bool(array, ctx),
        DataType::Int8 => to_arrow_primitive::<Int8Type>(array, ctx),
        DataType::Int16 => to_arrow_primitive::<Int16Type>(array, ctx),
        DataType::Int32 => to_arrow_primitive::<Int32Type>(array, ctx),
        DataType::Int64 => to_arrow_primitive::<Int64Type>(array, ctx),
        DataType::UInt8 => to_arrow_primitive::<UInt8Type>(array, ctx),
        DataType::UInt16 => to_arrow_primitive::<UInt16Type>(array, ctx),
        DataType::UInt32 => to_arrow_primitive::<UInt32Type>(array, ctx),
        DataType::UInt64 => to_arrow_primitive::<UInt64Type>(array, ctx),
        DataType::Float16 => to_arrow_primitive::<Float16Type>(array, ctx),
        DataType::Float32 => to_arrow_primitive::<Float32Type>(array, ctx),
        DataType::Float64 => to_arrow_primitive::<Float64Type>(array, ctx),
        DataType::Binary => to_arrow_byte_array::<BinaryType>(array, ctx),
        DataType::LargeBinary => to_arrow_byte_array::<LargeBinaryType>(array, ctx),
        DataType::Utf8 => to_arrow_byte_array::<Utf8Type>(array, ctx),
        DataType::LargeUtf8 => to_arrow_byte_array::<LargeUtf8Type>(array, ctx),
        DataType::BinaryView => to_arrow_byte_view::<BinaryViewType>(array, options, ctx),
        DataType::Utf8View => to_arrow_byte_view::<StringViewType>(array, options, ctx),
        dt @ (DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..)) => to_arrow_decimal(array, dt, ctx),
        dt @ (DataType::Date32 | DataType::Date64) => to_arrow_date(array, dt, ctx),
        dt @ (DataType::Time32(_) | DataType::Time64(_)) => to_arrow_time(array, dt, ctx),
        dt @ DataType::Timestamp(..) => to_arrow_timestamp(array, dt, ctx),
        dt @ DataType::Duration(_) => to_arrow_duration(array, dt, ctx),
        DataType::FixedSizeBinary(width) => to_arrow_fixed_size_binary(array, *width, ctx),
        _ => vortex_bail!("Conversion to Arrow type {resolved_type} is not supported"),
    }
}

/// Determine the preferred (cheapest) Arrow type for an array.
///
/// For most arrays, this returns the canonical Arrow type for the array's dtype.
/// However, some encodings have cheaper Arrow representations:
/// - `VarBinArray`: Uses `Utf8`/`Binary` (offset-based) instead of `Utf8View`/`BinaryView`
/// - `ListArray`: Uses `List` instead of `ListView`
fn infer_nearest_arrow_type(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<DataType> {
    Ok(infer_nearest_arrow_field(array, "", ctx)?
        .data_type()
        .clone())
}

/// Determine the preferred (cheapest) Arrow [`Field`] for an array.
///
/// Unlike [`infer_nearest_arrow_type`] this preserves the Field-level `ARROW:extension:name`
/// metadata that export plugins assign, which a bare [`DataType`] cannot carry.
pub(crate) fn infer_nearest_arrow_field(
    array: &ArrayRef,
    name: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Field> {
    let mut layers = Vec::new();
    let mut cur = array.clone();
    while let Some(list) = cur.as_opt::<List>() {
        let offsets_ptype = PType::try_from(list.offsets().dtype())?;
        let use_large = matches!(offsets_ptype, PType::I64 | PType::U64);
        let elem = list.elements().clone();
        layers.push((use_large, list.dtype().is_nullable()));
        cur = elem;
    }

    let leaf_name = if layers.is_empty() {
        name
    } else {
        Field::LIST_FIELD_DEFAULT_NAME
    };
    let mut field = if let Some(varbin) = cur.as_opt::<VarBin>() {
        let offsets_ptype = PType::try_from(varbin.offsets().dtype())?;
        let use_large = matches!(offsets_ptype, PType::I64 | PType::U64);
        let data_type = match (varbin.dtype(), use_large) {
            (DType::Utf8(_), false) => DataType::Utf8,
            (DType::Utf8(_), true) => DataType::LargeUtf8,
            (DType::Binary(_), false) => DataType::Binary,
            (DType::Binary(_), true) => DataType::LargeBinary,
            _ => unreachable!("VarBinArray must have Utf8 or Binary dtype"),
        };
        Field::new(leaf_name, data_type, cur.dtype().is_nullable())
    } else {
        ctx.session()
            .clone()
            .arrow()
            .to_arrow_field(leaf_name, cur.dtype())?
    };

    for (idx, (use_large, nullable)) in layers.into_iter().enumerate().rev() {
        let wrapper_name = if idx == 0 {
            name
        } else {
            Field::LIST_FIELD_DEFAULT_NAME
        };
        let elem = FieldRef::new(field);
        let data_type = if use_large {
            DataType::LargeList(elem)
        } else {
            DataType::List(elem)
        };
        field = Field::new(wrapper_name, data_type, nullable);
    }

    Ok(field)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::LazyLock;

    use arrow_array::Array;
    use arrow_array::ArrayRef as ArrowArrayRef;
    use arrow_array::BinaryArray;
    use arrow_array::Date32Array;
    use arrow_array::Float64Array;
    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::LargeStringArray;
    use arrow_array::Time32SecondArray;
    use arrow_array::TimestampMicrosecondArray;
    use arrow_array::TimestampMillisecondArray;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::TimeUnit;
    use rstest::rstest;
    use vortex_array::ArrayRef;
    use vortex_array::IntoArray;
    use vortex_array::VortexSessionExecute;
    use vortex_array::arrays::BoolArray;
    use vortex_array::arrays::ConstantArray;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::arrays::StructArray;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::dtype::DType;
    use vortex_array::dtype::Nullability;
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexExpect;
    use vortex_error::VortexResult;
    use vortex_expr::ArrayExprExt;
    use vortex_expr::root;
    use vortex_functions::expr::ext_storage;
    use vortex_session::VortexSession;
    use vortex_temporal::arrays::TemporalArray;
    use vortex_temporal::datetime::TimeUnit as VortexTimeUnit;
    use vortex_temporal::datetime::Timestamp;

    use crate::ExecuteArrowExt;

    static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
        let session = VortexSession::empty();
        vortex_temporal::initialize(&session);
        session
    });

    /// An export unwraps an extension array only on request, so a target without extension
    /// metadata must describe the type, whatever the values or the nesting.
    #[rstest]
    #[case::storage(timestamps(), Field::new("ts", DataType::Int64, false))]
    #[case::dictionary_of_storage(timestamps(), dictionary_field(DataType::Int64))]
    #[case::null_dictionary_of_storage(null_timestamps(), dictionary_field(DataType::Int64))]
    #[case::nested_storage(
        StructArray::from_fields(&[("ts", timestamps())])
            .vortex_expect("a struct of one field is valid")
            .into_array(),
        Field::new_struct("s", vec![Field::new("ts", DataType::Int64, false)], false),
    )]
    fn export_rejects_targets_that_drop_the_extension(
        #[case] input: ArrayRef,
        #[case] target: Field,
    ) {
        let error = input
            .execute_arrow(Some(&target), &mut SESSION.create_execution_ctx())
            .expect_err("the target does not describe the timestamp");
        assert!(
            error.to_string().contains("does not describe it"),
            "{error}"
        );
    }

    #[test]
    fn ext_storage_exports_timestamp_storage() -> VortexResult<()> {
        let mut ctx = SESSION.create_execution_ctx();
        let target = Field::new("ts", DataType::Int64, false);

        let exported = timestamps()
            .apply(&ext_storage(root()))?
            .execute_arrow(Some(&target), &mut ctx)?;

        assert_eq!(
            exported.to_data(),
            Int64Array::from(vec![1_000, 2_000]).to_data(),
        );
        Ok(())
    }

    #[test]
    fn timestamp_exports_to_dictionary_of_timestamps() -> VortexResult<()> {
        let target = dictionary_field(DataType::Timestamp(TimeUnit::Millisecond, None));

        let exported =
            timestamps().execute_arrow(Some(&target), &mut SESSION.create_execution_ctx())?;

        assert_eq!(exported.data_type(), target.data_type());
        Ok(())
    }

    #[rstest]
    #[case::date(
        TemporalArray::new_date(primitive(), VortexTimeUnit::Days),
        Arc::new(Date32Array::from(vec![1, 2])),
    )]
    #[case::time(
        TemporalArray::new_time(primitive(), VortexTimeUnit::Seconds),
        Arc::new(Time32SecondArray::from(vec![1, 2])),
    )]
    #[case::timestamp(
        TemporalArray::new_timestamp(
            PrimitiveArray::from_option_iter([Some(1_000i64), None, Some(2_000)]).into_array(),
            VortexTimeUnit::Milliseconds,
            Some("UTC".into()),
        ),
        Arc::new(
            TimestampMillisecondArray::from(vec![Some(1_000), None, Some(2_000)])
                .with_timezone("UTC"),
        ),
    )]
    fn exports_native_temporals(
        #[case] input: TemporalArray,
        #[case] expected: ArrowArrayRef,
    ) -> VortexResult<()> {
        let mut ctx = SESSION.create_execution_ctx();
        let exported = input.execute_arrow(None, &mut ctx)?;
        assert_eq!(exported.to_data(), expected.to_data());
        Ok(())
    }

    fn timestamps() -> ArrayRef {
        TemporalArray::new_timestamp(
            PrimitiveArray::from_iter([1_000i64, 2_000]).into_array(),
            VortexTimeUnit::Milliseconds,
            None,
        )
        .into_array()
    }

    fn null_timestamps() -> ArrayRef {
        let dtype = Timestamp::new(VortexTimeUnit::Milliseconds, Nullability::Nullable);
        ConstantArray::new(Scalar::null(DType::Extension(dtype.erased())), 2).into_array()
    }

    fn dictionary_field(values: DataType) -> Field {
        Field::new(
            "ts",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(values)),
            true,
        )
    }

    fn utf8() -> ArrayRef {
        VarBinViewArray::from_iter_str(["a", "bb"]).into_array()
    }

    fn primitive() -> ArrayRef {
        PrimitiveArray::from_iter([1i32, 2]).into_array()
    }

    fn boolean() -> ArrayRef {
        BoolArray::from_iter([true, false]).into_array()
    }

    fn list_target() -> DataType {
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))
    }

    fn map_target() -> DataType {
        let entries = Field::new_struct(
            "entries",
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Int32, true),
            ],
            false,
        );
        DataType::Map(Arc::new(entries), false)
    }

    /// Must error rather than panic inside `execute::<T>`.
    #[rstest]
    #[case::bool_from_utf8(utf8(), DataType::Boolean)]
    #[case::bool_from_primitive(primitive(), DataType::Boolean)]
    #[case::null_from_utf8(utf8(), DataType::Null)]
    #[case::null_from_primitive(primitive(), DataType::Null)]
    #[case::decimal_from_utf8(utf8(), DataType::Decimal128(10, 2))]
    #[case::decimal_from_primitive(primitive(), DataType::Decimal128(10, 2))]
    #[case::list_from_utf8(utf8(), list_target())]
    #[case::list_from_primitive(primitive(), list_target())]
    #[case::list_view_from_primitive(
        primitive(),
        DataType::ListView(Arc::new(Field::new("item", DataType::Int32, true)))
    )]
    #[case::fixed_size_list_from_utf8(
        utf8(),
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 2)
    )]
    #[case::map_from_primitive(primitive(), map_target())]
    #[case::byte_from_primitive(primitive(), DataType::Utf8)]
    #[case::byte_from_bool(boolean(), DataType::Binary)]
    fn incompatible_target_returns_error(#[case] array: ArrayRef, #[case] target: DataType) {
        let mut ctx = SESSION.create_execution_ctx();
        let field = Field::new("f", target.clone(), array.dtype().is_nullable());

        let result = array.execute_arrow(Some(&field), &mut ctx);

        assert!(
            result.is_err(),
            "expected an error exporting to {target:?}, got Ok"
        );
    }

    /// Cross-class conversions that are genuinely supported must keep working.
    #[rstest]
    #[case::bool_to_int32(boolean(), DataType::Int32, Arc::new(Int32Array::from(vec![1, 0])))]
    #[case::bool_to_float64(boolean(), DataType::Float64, Arc::new(Float64Array::from(vec![1., 0.])))]
    #[case::primitive_to_int64(primitive(), DataType::Int64, Arc::new(Int64Array::from(vec![1, 2])))]
    #[case::primitive_to_date32(primitive(), DataType::Date32, Arc::new(Date32Array::from(vec![1, 2])))]
    #[case::primitive_to_timestamp(primitive(), DataType::Timestamp(TimeUnit::Microsecond, None), Arc::new(TimestampMicrosecondArray::from(vec![1, 2])))]
    #[case::utf8_to_binary(utf8(), DataType::Binary, Arc::new(BinaryArray::from(vec![b"a".as_slice(), b"bb".as_slice()])))]
    #[case::utf8_to_large_utf8(utf8(), DataType::LargeUtf8, Arc::new(LargeStringArray::from(vec!["a", "bb"])))]
    fn supported_cross_class_target_still_works(
        #[case] array: ArrayRef,
        #[case] target: DataType,
        #[case] expected: ArrowArrayRef,
    ) {
        let mut ctx = SESSION.create_execution_ctx();
        let field = Field::new("f", target, array.dtype().is_nullable());

        let result = array.execute_arrow(Some(&field), &mut ctx);

        assert_eq!(result.unwrap().to_data(), expected.to_data());
    }

    mod deep_tests {
        use std::thread;

        use arrow_array::Array as ArrowArray;
        use arrow_array::ArrayRef as ArrowArrayRef;
        use vortex_array::ArrayRef;
        use vortex_array::IntoArray;
        use vortex_array::VortexSessionExecute;
        use vortex_array::arrays::ListArray;
        use vortex_array::arrays::PrimitiveArray;
        use vortex_array::arrays::VarBinArray;
        use vortex_array::dtype::DType;
        use vortex_array::dtype::Nullability;
        use vortex_array::validity::Validity;
        use vortex_error::VortexResult;
        use vortex_error::vortex_err;

        use super::SESSION;
        use crate::ExecuteArrowExt;
        use crate::executor::infer_nearest_arrow_field;

        #[test]
        fn deep_infer_and_execute_list_varbin_on_small_stack() -> VortexResult<()> {
            let depth = 2048;
            let mut build_ctx = SESSION.create_execution_ctx();
            let mut array: ArrayRef =
                VarBinArray::from_vec(vec!["alpha", "beta"], DType::Utf8(Nullability::NonNullable))
                    .into_array();
            for _ in 0..depth {
                let offsets = PrimitiveArray::from_iter([0i32, 1, 2]).into_array();
                array = ListArray::try_new(array, offsets, Validity::NonNullable, &mut build_ctx)?
                    .into_array();
            }

            let handle = thread::Builder::new()
                .stack_size(128 * 1024)
                .spawn(move || -> VortexResult<ArrowArrayRef> {
                    let mut ctx = SESSION.create_execution_ctx();
                    let inferred = infer_nearest_arrow_field(&array, "root", &mut ctx)?;
                    assert_eq!(inferred.name(), "root");
                    let arrow = array.execute_arrow(None, &mut ctx)?;
                    assert_eq!(arrow.len(), 2);
                    Ok(arrow)
                })
                .map_err(|err| vortex_err!("spawn 128 KiB thread: {err}"))?;

            let arrow = handle
                .join()
                .map_err(|err| vortex_err!("128 KiB thread panicked: {err:?}"))??;
            assert_eq!(arrow.len(), 2);
            Ok(())
        }
    }
}

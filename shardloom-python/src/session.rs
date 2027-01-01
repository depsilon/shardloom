use super::{native_error, plan::NativePlan, resources::NativeResources, result::NativeResult};
use arrow_array::{RecordBatch, RecordBatchReader, ffi_stream::RecordBatchStreamReader};
use arrow_pyarrow::FromPyArrow as _;
use pyo3::{
    exceptions::{PyRuntimeError, PyTypeError, PyValueError},
    prelude::*,
    types::{PyBool, PyBytes, PyFloat, PyInt},
};
use shardloom_core::{ExecutionResources, FloatPolicy, RecursionLimit, Result, ShardLoomError};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_runtime::native::{EmbeddedExecutionOwner, SqlSource, SqlSourceBinding};
use shardloom_vortex::{
    resident_memory_source::{MemoryBatchSourceBuilder, ResidentMemorySource},
    resident_session::ConfigurableResidentSession,
};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

type TableSourceDeclaration = (String, String, Option<i64>, Option<u64>, Option<String>);

// The low-level counted form predates bounded declarations. Both bind the
// same inert source and only acquire native storage when the action starts.
#[derive(FromPyObject)]
enum RangeDeclaration {
    Bounds(String, String, i64, i64, i64, bool),
    Counted(String, String, i64, i64, usize),
}

struct Lifecycle {
    closed: bool,
    cancellation: CancellationToken,
}

pub(super) struct SessionOwner {
    pub(super) runtime: EmbeddedExecutionOwner,
    lifecycle: Mutex<Lifecycle>,
}

impl SessionOwner {
    pub(super) fn begin(&self) -> Result<CancellationToken> {
        shardloom_vortex::application_batch::check_application_callback_reentry()?;
        let state = self
            .lifecycle
            .lock()
            .map_err(|_| failed("session lifecycle poisoned"))?;
        if state.closed {
            return Err(failed(
                "session is closed; retained completed results remain valid",
            ));
        }
        Ok(state.cancellation.clone())
    }

    pub(super) fn resources(
        &self,
        supplied: Option<&NativeResources>,
    ) -> Result<ExecutionResources> {
        self.runtime.resources(supplied.map(|value| value.value))
    }

    pub(super) fn begin_operation(
        &self,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<CancellationToken> {
        let timeout = timeout_duration(timeout)?;
        operation_cancellation(self.begin().map_err(native_error)?, timeout).map_err(native_error)
    }
}

pub(super) fn timeout_duration(timeout: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Duration>> {
    timeout
        .map(|value| {
            if value.is_instance_of::<PyBool>()
                || !(value.is_instance_of::<PyInt>() || value.is_instance_of::<PyFloat>())
            {
                return Err(PyTypeError::new_err(
                    "timeout must be a finite nonnegative number of seconds",
                ));
            }
            Duration::try_from_secs_f64(value.extract::<f64>()?).map_err(|_| {
                PyValueError::new_err("timeout must be a finite nonnegative number of seconds")
            })
        })
        .transpose()
}

pub(super) fn operation_cancellation(
    parent: CancellationToken,
    timeout: Option<Duration>,
) -> Result<CancellationToken> {
    let token = if let Some(timeout) = timeout {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| failed("timeout exceeds the monotonic clock's supported range"))?;
        parent.with_deadline(deadline)
    } else {
        parent
    };
    token.check()?;
    Ok(token)
}

#[pyclass(name = "Session", module = "shardloom._native", frozen)]
pub(super) struct NativeSession {
    pub(super) owner: Arc<SessionOwner>,
}

#[pyclass(name = "Source", module = "shardloom._native", frozen)]
pub(super) struct NativeSource {
    pub(super) source: ResidentMemorySource,
    pub(super) _controller: ConfigurableResidentSession,
}

#[pymethods]
impl NativeSource {
    #[getter]
    fn schema_json(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyString>> {
        py.detach(|| {
            let schema = self.source.schema_json()?;
            Ok(Python::attach(|py| {
                pyo3::types::PyString::new(py, schema.value()).unbind()
            }))
        })
        .map_err(native_error)
    }

    #[getter]
    fn row_count(&self) -> usize {
        self.source.row_count()
    }

    #[getter]
    fn input_columnar_buffer_bytes_copied(&self) -> u64 {
        self.source.intake_columnar_buffer_bytes_copied()
    }

    #[getter]
    fn intake_transfer_report(&self) -> std::collections::BTreeMap<&'static str, u64> {
        let report = self.source.intake_transfer_report();
        [
            (
                "encoded_array_nodes_copied",
                report.encoded_array_nodes_copied,
            ),
            ("encoded_buffer_copies", report.encoded_buffer_copies),
            (
                "encoded_buffer_bytes_copied",
                report.encoded_buffer_bytes_copied,
            ),
            ("reused_array_references", report.reused_array_references),
            ("reused_buffer_references", report.reused_buffer_references),
            ("materialized_batches", report.materialized_batches),
            ("materialized_rows", report.materialized_rows),
            ("retained_metadata_bytes", report.retained_metadata_bytes),
            (
                "provider_scratch_peak_reserved_bytes",
                report.provider_scratch_peak_reserved_bytes,
            ),
            ("ipc_transport_bytes", report.ipc_transport_bytes),
            ("ipc_buffer_bytes_copied", report.ipc_buffer_bytes_copied),
            (
                "ipc_decode_workspace_peak_reserved_bytes",
                report.ipc_decode_workspace_peak_reserved_bytes,
            ),
            (
                "ipc_coordinate_arrays_executed",
                report.ipc_coordinate_arrays_executed,
            ),
            (
                "ipc_coordinate_values_checked",
                report.ipc_coordinate_values_checked,
            ),
        ]
        .into_iter()
        .collect()
    }
}

#[pymethods]
impl NativeSession {
    #[new]
    #[pyo3(signature = (resources=None, *, memory_limit_bytes=None, parallelism_limit=None, float_policy="strict", recursion_limit=None))]
    fn new(
        py: Python<'_>,
        resources: Option<&NativeResources>,
        memory_limit_bytes: Option<&Bound<'_, PyAny>>,
        parallelism_limit: Option<&Bound<'_, PyAny>>,
        float_policy: &str,
        recursion_limit: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let resources = resources.map(|value| value.value);
        let limits = super::resources::parse_limits(memory_limit_bytes, parallelism_limit)?;
        let float_policy = FloatPolicy::parse(float_policy).map_err(native_error)?;
        let recursion_limit = recursion_limit
            .map(|value| {
                if value.is_instance_of::<PyBool>() || !value.is_instance_of::<PyInt>() {
                    return Err(PyValueError::new_err(
                        "recursion_limit must be a positive integer",
                    ));
                }
                let value = value.extract::<u64>().map_err(|_| {
                    PyValueError::new_err(
                        "recursion_limit must fit unsigned 64-bit iteration counts",
                    )
                })?;
                RecursionLimit::new(value).map_err(native_error)
            })
            .transpose()?
            .unwrap_or_default();
        let runtime = py
            .detach(|| {
                EmbeddedExecutionOwner::new_with_policies(
                    resources,
                    limits,
                    float_policy,
                    recursion_limit,
                )
            })
            .map_err(native_error)?;
        Ok(Self {
            owner: Arc::new(SessionOwner {
                runtime,
                lifecycle: Mutex::new(Lifecycle {
                    closed: false,
                    cancellation: CancellationToken::default(),
                }),
            }),
        })
    }

    #[getter]
    fn float_policy(&self) -> &'static str {
        self.owner.runtime.float_policy().as_str()
    }

    #[getter]
    fn recursion_limit(&self) -> u64 {
        self.owner.runtime.recursion_limit().get()
    }

    /// Copy immutable Python bytes into an admitted native managed object.
    #[pyo3(signature = (data, *, resources=None, timeout=None))]
    fn binary_object(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyBytes>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<super::binary_object::NativeBinaryObject> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        let bytes = data.as_bytes();
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, resources, controller| {
                    Ok(super::binary_object::NativeBinaryObject {
                        value: session.binary_object(bytes, &cancellation)?,
                        owner: super::binary_object::ObjectOwner {
                            controller: controller.clone(),
                            resources,
                            session: session.clone(),
                        },
                    })
                },
            )
        })
        .map_err(|failure| failure.into_python(native_error))
    }

    /// Explicit local external ownership; row export never reads the payload.
    #[pyo3(signature = (path, start, end, *, resources=None, timeout=None))]
    #[allow(clippy::needless_pass_by_value)] // PyO3 extracts an owned path for the detached native call.
    fn external_binary_object(
        &self,
        py: Python<'_>,
        path: std::path::PathBuf,
        start: &Bound<'_, PyAny>,
        end: &Bound<'_, PyAny>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<super::binary_object::NativeBinaryObject> {
        let range = super::binary_object::unsigned(start, "start")?
            ..super::binary_object::unsigned(end, "end")?;
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, resources, controller| {
                    Ok(super::binary_object::NativeBinaryObject {
                        value: session.external_binary_object(&path, range, &cancellation)?,
                        owner: super::binary_object::ObjectOwner {
                            controller: controller.clone(),
                            resources,
                            session: session.clone(),
                        },
                    })
                },
            )
        })
        .map_err(|failure| failure.into_python(native_error))
    }

    #[pyo3(signature = (directory, max_bytes, *, resources=None, timeout=None))]
    #[allow(clippy::needless_pass_by_value)] // PyO3 extracts an owned path for the detached native call.
    fn binary_object_store(
        &self,
        py: Python<'_>,
        directory: std::path::PathBuf,
        max_bytes: &Bound<'_, PyAny>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<super::binary_object::NativeBinaryObjectStore> {
        let max_bytes = super::binary_object::unsigned(max_bytes, "max_bytes")?;
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, resources, controller| {
                    Ok(super::binary_object::NativeBinaryObjectStore {
                        value: session.binary_object_store(&directory, max_bytes)?,
                        owner: super::binary_object::ObjectOwner {
                            controller: controller.clone(),
                            resources,
                            session: session.clone(),
                        },
                        session: Arc::clone(&self.owner),
                    })
                },
            )
        })
        .map_err(|failure| failure.into_python(native_error))
    }

    #[pyo3(signature = (object, *, resources=None, timeout=None))]
    fn import_binary_object(
        &self,
        py: Python<'_>,
        object: &super::binary_object::NativeBinaryObject,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<super::binary_object::NativeBinaryObject> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, resources, controller| {
                    Ok(super::binary_object::NativeBinaryObject {
                        value: session.import_binary_object(&object.value, &cancellation)?,
                        owner: super::binary_object::ObjectOwner {
                            controller: controller.clone(),
                            resources,
                            session: session.clone(),
                        },
                    })
                },
            )
        })
        .map_err(|failure| failure.into_python(native_error))
    }

    #[pyo3(signature = (*, resources=None))]
    fn binary_object_snapshot(
        &self,
        py: Python<'_>,
        resources: Option<&NativeResources>,
    ) -> PyResult<std::collections::BTreeMap<&'static str, u64>> {
        let cancellation = self.owner.begin().map_err(native_error)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, _, _| {
                    let snapshot = session.binary_object_snapshot()?;
                    Ok([
                        ("managed_objects", snapshot.managed_objects as u64),
                        ("managed_bytes", snapshot.managed_bytes),
                        ("payload_read_requests", snapshot.payload_read_requests),
                        ("payload_read_bytes", snapshot.payload_read_bytes),
                        ("delivered_bytes", snapshot.delivered_bytes),
                    ]
                    .into_iter()
                    .collect())
                },
            )
        })
        .map_err(|failure| failure.into_python(native_error))
    }

    /// Invoke the shared command dispatcher with this session's ownership and
    /// cancellation. Each data handler parses and admits its own complete call.
    #[pyo3(signature = (args, *, timeout=None))]
    fn command(
        &self,
        py: Python<'_>,
        args: Vec<String>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<String> {
        let cancellation = self.owner.begin_operation(timeout)?;
        py.detach(|| {
            shardloom_runtime::native::command_json_in_owner(
                args,
                &self.owner.runtime,
                &cancellation,
            )
        })
        .map_err(native_error)
    }

    /// Construct a native plan declaration without inspecting any source.
    #[pyo3(signature = (arguments))]
    fn workflow(&self, py: Python<'_>, arguments: Vec<String>) -> PyResult<NativePlan> {
        self.owner.begin().map_err(native_error)?;
        let declaration = py
            .detach(|| shardloom_runtime::native::NativeWorkflowDeclaration::new(arguments))
            .map_err(native_error)?;
        Ok(NativePlan::workflow(Arc::clone(&self.owner), declaration))
    }

    /// Construct a native SQL declaration without inspecting any source.
    #[allow(clippy::needless_pass_by_value)] // PyO3 sequences own their borrowed Python plan guards.
    #[pyo3(signature = (statement, *, files=Vec::new(), tables=Vec::new(), sources=Vec::new(), batches=Vec::new(), ranges=Vec::new(), relations=Vec::new(), parameters=Vec::new(), spill=None))]
    #[allow(clippy::too_many_arguments)] // Explicit bindings at the Python boundary.
    fn sql(
        &self,
        statement: String,
        files: Vec<(String, String, Option<String>)>,
        tables: Vec<TableSourceDeclaration>,
        sources: Vec<(String, PyRef<'_, NativeSource>)>,
        batches: Vec<super::batch_input::BatchArgument>,
        ranges: Vec<RangeDeclaration>,
        relations: Vec<(String, PyRef<'_, NativePlan>)>,
        parameters: Vec<(String, PyRef<'_, super::expression::NativeExpression>)>,
        spill: Option<String>,
    ) -> PyResult<NativePlan> {
        self.owner.begin().map_err(native_error)?;
        let declarations = relations
            .iter()
            .map(|(name, plan)| Ok((name.clone(), plan.declaration(&self.owner)?)))
            .collect::<PyResult<Vec<_>>>()?;
        let mut values = std::collections::BTreeMap::new();
        for (name, expression) in parameters {
            if values.insert(name, (*expression.value).clone()).is_some() {
                return Err(PyValueError::new_err(
                    "SQL parameter names must be distinct",
                ));
            }
        }
        let bindings = source_bindings(files, tables, sources, ranges).map_err(native_error)?;
        let declaration = Arc::new(
            shardloom_runtime::native::NativeRelationDeclaration::sql_with_named_sources(
                &statement,
                declarations,
                values,
                bindings
                    .iter()
                    .map(|binding| binding.reference.as_str())
                    .chain(batches.iter().map(|batch| batch.0.as_str())),
            )
            .map_err(super::sql_admission_error)?,
        );
        let parents = declaration
            .input_indices()
            .map(|index| &*relations[index].1)
            .collect::<Vec<_>>();
        NativePlan::relation(
            Arc::clone(&self.owner),
            declaration,
            bindings,
            batches
                .into_iter()
                .map(TryInto::try_into)
                .collect::<PyResult<_>>()?,
            &parents,
            spill,
        )
    }

    /// Bind a typed native relation without rendering or parsing SQL text.
    #[allow(clippy::needless_pass_by_value)] // PyO3 sequences own their borrowed Python plan guards.
    #[pyo3(signature = (relation, *, files=Vec::new(), tables=Vec::new(), sources=Vec::new(), batches=Vec::new(), ranges=Vec::new(), inputs=Vec::new(), spill=None))]
    #[allow(clippy::too_many_arguments)] // Explicit bindings at the Python boundary.
    fn plan(
        &self,
        relation: &super::relation::NativeRelation,
        files: Vec<(String, String, Option<String>)>,
        tables: Vec<TableSourceDeclaration>,
        sources: Vec<(String, PyRef<'_, NativeSource>)>,
        batches: Vec<super::batch_input::BatchArgument>,
        ranges: Vec<RangeDeclaration>,
        inputs: Vec<PyRef<'_, NativePlan>>,
        spill: Option<String>,
    ) -> PyResult<NativePlan> {
        self.owner.begin().map_err(native_error)?;
        for input in &inputs {
            input.declaration(&self.owner)?;
        }
        NativePlan::relation(
            Arc::clone(&self.owner),
            Arc::clone(&relation.declaration),
            source_bindings(files, tables, sources, ranges).map_err(native_error)?,
            batches
                .into_iter()
                .map(TryInto::try_into)
                .collect::<PyResult<_>>()?,
            &inputs.iter().map(|input| &**input).collect::<Vec<_>>(),
            spill,
        )
    }

    /// Reuse a bounded classification against the exact completed input. No
    /// Python values become payload and the original producer is never reopened.
    #[pyo3(name = "_selected_result", signature = (result, flags, *, resources=None, timeout=None))]
    fn selected_result(
        &self,
        py: Python<'_>,
        result: &NativeResult,
        flags: &Bound<'_, PyBytes>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<NativeSource> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        let flags = flags.as_bytes();
        let result = result.retained();
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, _, controller| {
                    Ok(NativeSource {
                        source: ResidentMemorySource::from_selected_result(
                            session,
                            &result,
                            flags,
                            &cancellation,
                        )?,
                        _controller: controller.clone(),
                    })
                },
            )
            .map_err(|failure| failure.into_python(native_error))
        })
    }

    /// Copy columnar producer buffers into admitted native owners, without JSON
    /// cells or Python rows. Producer callbacks run only after resource admission.
    #[pyo3(name = "from_arrow", signature = (producer, *, resources=None, timeout=None))]
    fn import_arrow(
        &self,
        py: Python<'_>,
        producer: Py<PyAny>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<NativeSource> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(move || {
            let mut python_error = None;
            let source = super::failure::with_resources(&self.owner.runtime, resources, &cancellation, |session, _, controller| {
                let native_result = Python::attach(|py| {
                    producer.bind(py).extract::<PyRef<'_, NativeResult>>()
                        .ok().map(|result| result.retained())
                });
                if let Some(result) = &native_result {
                    return Ok(NativeSource {
                        source: ResidentMemorySource::from_completed_result_in_session(session, result, &cancellation)?,
                        _controller: controller.clone(),
                    });
                }
                let native_source = Python::attach(|py| {
                    producer.bind(py).extract::<PyRef<'_, NativeSource>>().ok().map(|source| source.source.clone())
                });
                if let Some(source) = native_source {
                    return Ok(NativeSource {
                        source: source.in_session(session, &cancellation)?,
                        _controller: controller.clone(),
                    });
                }
                let mut builder = MemoryBatchSourceBuilder::new(session, cancellation.clone())?;
                let imported = Python::attach(|py| {
                    let producer = producer.bind(py);
                    if !producer.hasattr("__arrow_c_stream__")? {
                        return Err(PyTypeError::new_err("native columnar input requires __arrow_c_stream__; no row conversion is implied"));
                    }
                    RecordBatchStreamReader::from_pyarrow_bound(producer)
                });
                let mut reader = match imported {
                    Ok(reader) => reader,
                    Err(error) => {
                        python_error = Some(error);
                        return Err(failed("columnar producer did not supply an admitted Arrow stream"));
                    }
                };
                let schema = reader.schema();
                let mut batches = 0_u64;
                loop {
                    cancellation.check()?;
                    // A Python-backed producer may need the interpreter for its
                    // callback. Native copying/execution remains detached.
                    let batch = Python::attach(|_| reader.next());
                    let Some(batch) = batch else { break; };
                    let batch = batch.map_err(|error| failed(&format!("columnar producer: {error}")))?;
                    if batch.schema() != schema {
                        return Err(failed("columnar producer changed its declared schema"));
                    }
                    builder.push_arrow(batch)?;
                    batches = batches.checked_add(1).ok_or_else(|| failed("columnar input batch count overflow"))?;
                }
                if batches == 0 {
                    builder.push_arrow(RecordBatch::new_empty(schema))?;
                }
                cancellation.check()?;
                Ok(NativeSource { source: builder.finish()?, _controller: controller.clone() })
            });
            source.map_err(|failure| failure.into_python(|error| python_error.unwrap_or_else(|| native_error(error))))
        })
    }

    /// Import complete pinned native messages. Immutable bytes remain borrowed
    /// through intake; no Python callback, capsule or implicit conversion runs.
    #[pyo3(name = "from_vortex_ipc", signature = (array_message, *, dtype_message, resources=None, timeout=None))]
    fn import_vortex_ipc(
        &self,
        py: Python<'_>,
        array_message: &Bound<'_, PyBytes>,
        dtype_message: &Bound<'_, PyBytes>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<NativeSource> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        let array_message = array_message.as_bytes();
        let dtype_message = dtype_message.as_bytes();
        py.detach(|| {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, _, controller| {
                    Ok(NativeSource {
                        source: ResidentMemorySource::from_vortex_ipc(
                            session,
                            dtype_message,
                            array_message,
                            &cancellation,
                        )?,
                        _controller: controller.clone(),
                    })
                },
            )
            .map_err(|failure| failure.into_python(native_error))
        })
    }

    #[pyo3(name = "from_range", signature = (name, start, step, rows, *, resources=None, timeout=None))]
    #[allow(clippy::too_many_arguments)] // Mirrors the public range and operation-control arguments.
    fn create_range(
        &self,
        py: Python<'_>,
        name: String,
        start: i64,
        step: i64,
        rows: usize,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<NativeSource> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(move || {
            super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, _, controller| {
                    Ok(NativeSource {
                        source: ResidentMemorySource::from_int64_range(
                            session, &name, start, step, rows,
                        )?,
                        _controller: controller.clone(),
                    })
                },
            )
            .map_err(|failure| failure.into_python(native_error))
        })
    }

    /// Convert ordinary Python mappings in admitted native batches. No cell is
    /// encoded as JSON and no external library evaluates or converts the rows.
    #[pyo3(name = "from_rows", signature = (rows, *, fields=None, resources=None, timeout=None))]
    fn import_rows(
        &self,
        py: Python<'_>,
        rows: Py<PyAny>,
        fields: Option<Vec<(String, String)>>,
        resources: Option<&NativeResources>,
        timeout: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<NativeSource> {
        let cancellation = self.owner.begin_operation(timeout)?;
        let resources = self.owner.resources(resources).map_err(native_error)?;
        py.detach(move || {
            let mut python_error = None;
            let source = super::failure::with_resources(
                &self.owner.runtime,
                resources,
                &cancellation,
                |session, _, controller| {
                    let mut builder = MemoryBatchSourceBuilder::new(session, cancellation.clone())?;
                    let converted = super::object_input::import_rows(
                        &rows,
                        fields.as_deref(),
                        &mut builder,
                        &cancellation,
                    );
                    if let Err(error) = converted {
                        python_error = Some(error);
                        return Err(failed("Python object input conversion failed"));
                    }
                    Ok(NativeSource {
                        source: builder.finish()?,
                        _controller: controller.clone(),
                    })
                },
            );
            source.map_err(|failure| {
                failure.into_python(|error| python_error.unwrap_or_else(|| native_error(error)))
            })
        })
    }

    /// Cancel current and queued calls while allowing subsequent calls to reuse
    /// the session with a fresh cancellation owner.
    fn cancel(&self) -> PyResult<()> {
        let mut state = self
            .owner
            .lifecycle
            .lock()
            .map_err(|_| PyRuntimeError::new_err("session lifecycle poisoned"))?;
        state.cancellation.cancel();
        state.cancellation = CancellationToken::default();
        Ok(())
    }

    /// Revoke new session work, cancel current calls, and release optional
    /// session-retained caches. Completed result owners retain their runtime,
    /// buffers and explicit export allocation.
    fn close(&self) -> PyResult<()> {
        {
            let mut state = self
                .owner
                .lifecycle
                .lock()
                .map_err(|_| PyRuntimeError::new_err("session lifecycle poisoned"))?;
            state.closed = true;
            state.cancellation.cancel();
        }
        self.owner.runtime.reclaim_optional_memory();
        Ok(())
    }

    /// Observe retained native reservations without admitting or executing work.
    fn snapshot(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
        let observed = self.owner.runtime.snapshot();
        let values = pyo3::types::PyDict::new(py);
        values.set_item("native_owner_initialized", observed.is_some())?;
        values.set_item(
            "memory_limit_bytes",
            observed.as_ref().map(|value| value.memory.limit_bytes),
        )?;
        values.set_item(
            "reserved_bytes",
            observed.as_ref().map(|value| value.memory.reserved_bytes),
        )?;
        values.set_item(
            "peak_reserved_bytes",
            observed
                .as_ref()
                .map(|value| value.memory.peak_reserved_bytes),
        )?;
        let admission = observed
            .as_ref()
            .and_then(|value| value.allocation_admission);
        values.set_item("allocation_sequence", admission.map(|a| a.sequence))?;
        values.set_item(
            "allocation_start_reserved_bytes",
            admission.map(|a| a.retained_bytes),
        )?;
        values.set_item(
            "allocation_peak_reserved_bytes",
            observed
                .as_ref()
                .map(|value| value.memory.allocation_peak_reserved_bytes),
        )?;
        values.set_item(
            "denied_reservations",
            observed
                .as_ref()
                .map(|value| value.memory.denied_reservations),
        )?;
        values.set_item(
            "admitted_max_parallelism",
            observed
                .as_ref()
                .map(|value| value.admitted_max_parallelism),
        )?;
        values.set_item(
            "prepared_source_opens",
            observed.as_ref().map(|value| value.prepared_source_opens),
        )?;
        values.set_item(
            "completed_executions",
            observed.as_ref().map(|value| value.completed_executions),
        )?;
        values.set_item(
            "scope",
            "shared_native_reservations;excludes_caller_memory_and_process_rss",
        )?;
        Ok(values.unbind())
    }
}

fn source_bindings(
    files: Vec<(String, String, Option<String>)>,
    tables: Vec<TableSourceDeclaration>,
    sources: Vec<(String, PyRef<'_, NativeSource>)>,
    ranges: Vec<RangeDeclaration>,
) -> Result<Vec<SqlSourceBinding>> {
    let mut bindings: Vec<_> = files
        .into_iter()
        .map(|(reference, format, schema)| SqlSourceBinding {
            reference,
            source: SqlSource::File { format, schema },
        })
        .chain(
            tables
                .into_iter()
                .map(
                    |(reference, format, snapshot_id, version, instant)| SqlSourceBinding {
                        reference,
                        source: SqlSource::Table {
                            format,
                            selection: shardloom_core::input::LocalTableSelection {
                                snapshot_id,
                                version,
                                instant,
                            },
                        },
                    },
                ),
        )
        .chain(
            sources
                .into_iter()
                .map(|(reference, source)| SqlSourceBinding {
                    reference,
                    source: SqlSource::Memory(source.source.clone()),
                }),
        )
        .collect();
    for range in ranges {
        let (reference, source) = match range {
            RangeDeclaration::Bounds(reference, column, start, end, step, inclusive) => (
                reference,
                SqlSource::range(column, start, end, step, inclusive)?,
            ),
            RangeDeclaration::Counted(reference, column, start, step, rows) => (
                reference,
                SqlSource::Range {
                    column,
                    start,
                    step,
                    rows,
                },
            ),
        };
        bindings.push(SqlSourceBinding { reference, source });
    }
    Ok(bindings)
}

pub(super) fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native Python boundary: {message}; no fallback execution was attempted"
    ))
}

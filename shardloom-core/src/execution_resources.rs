//! Per-operation allocation, before input inspection or native execution.
//!
//! This configuration grants permission; it neither allocates memory nor measures
//! usage. Native providers must attach the resolved values to their existing
//! shared memory and scheduling owners. No environment or hardware is inspected.

use crate::{Result, ShardLoomError};

/// Bytes in the public `memory_gb` unit, which denotes a binary GiB.
pub const BYTES_PER_GIB: u64 = 1 << 30;

/// Where a resolved execution resource value originated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionResourceOrigin {
    ExecutionCall,
    Context,
    Session,
    Environment,
    Platform,
    /// Estimated at local admission. This is never a caller-supplied origin.
    Automatic,
}

impl ExecutionResourceOrigin {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionCall => "execution_call",
            Self::Context => "context",
            Self::Session => "session",
            Self::Environment => "environment",
            Self::Platform => "platform",
            Self::Automatic => "automatic",
        }
    }
}

impl std::str::FromStr for ExecutionResourceOrigin {
    type Err = ShardLoomError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "execution_call" => Ok(Self::ExecutionCall),
            "context" => Ok(Self::Context),
            "session" => Ok(Self::Session),
            "environment" => Ok(Self::Environment),
            "platform" => Ok(Self::Platform),
            _ => Err(configuration_error(format!(
                "invalid execution resource origin {value:?}; expected execution_call, context, session, environment or platform"
            ))),
        }
    }
}

/// Optional declarations for resolution against an explicit inherited allocation.
///
/// Both memory spellings in one declaration conflict, even when numerically equal.
/// Strict resolution can inherit from a configured allocation. Only local
/// execution can ask a runtime for estimates of missing fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionResourceRequest {
    pub memory_gb: Option<u64>,
    pub memory_bytes: Option<u64>,
    pub max_parallelism: Option<usize>,
    pub origin: ExecutionResourceOrigin,
}

impl ExecutionResourceRequest {
    #[must_use]
    pub const fn new(origin: ExecutionResourceOrigin) -> Self {
        Self {
            memory_gb: None,
            memory_bytes: None,
            max_parallelism: None,
            origin,
        }
    }
}

/// Explicit deployment ceilings, independent of a requested job allocation.
///
/// These values must come from an authorized deployment configuration. This type
/// enforces them during resolution; it does not authenticate the configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionResourceLimits {
    memory_bytes: Option<u64>,
    max_parallelism: Option<usize>,
}

impl ExecutionResourceLimits {
    /// # Errors
    /// Rejects a supplied zero ceiling rather than interpreting it as unlimited.
    pub fn new(memory_bytes: Option<u64>, max_parallelism: Option<usize>) -> Result<Self> {
        require_positive(memory_bytes, "memory_bytes ceiling")?;
        if max_parallelism == Some(0) {
            return Err(configuration_error(
                "max_parallelism ceiling must be positive",
            ));
        }
        Ok(Self {
            memory_bytes,
            max_parallelism,
        })
    }

    #[must_use]
    pub const fn memory_bytes(self) -> Option<u64> {
        self.memory_bytes
    }

    #[must_use]
    pub const fn max_parallelism(self) -> Option<usize> {
        self.max_parallelism
    }

    /// Intersect two independent authorizations without relaxing either.
    #[must_use]
    pub fn intersect(self, other: Self) -> Self {
        Self {
            memory_bytes: smaller(self.memory_bytes, other.memory_bytes),
            max_parallelism: smaller(self.max_parallelism, other.max_parallelism),
        }
    }
}

/// Validated, immutable allocation for one complete native operation.
///
/// There is deliberately no `Default`. Memory is exact bytes and parallelism is
/// a positive ceiling on integer execution lanes, not a CPU quota or utilization
/// measurement. Each field retains its origin through partial call overrides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionResources {
    memory_bytes: u64,
    max_parallelism: usize,
    memory_origin: ExecutionResourceOrigin,
    parallelism_origin: ExecutionResourceOrigin,
    limits: Option<ExecutionResourceLimits>,
}

impl ExecutionResources {
    /// Restore a declaration crossing a transport boundary, validating its grant.
    ///
    /// Origins describe caller-supplied provenance. They do not authenticate a
    /// platform or authorize an increase beyond the supplied deployment ceilings.
    ///
    /// # Errors
    /// Rejects zero resources or allocations above an explicit ceiling.
    pub fn from_declaration(
        memory_bytes: u64,
        max_parallelism: usize,
        memory_origin: ExecutionResourceOrigin,
        parallelism_origin: ExecutionResourceOrigin,
        limits: Option<ExecutionResourceLimits>,
    ) -> Result<Self> {
        let mut resources = Self::resolve(
            ExecutionResourceRequest {
                memory_bytes: Some(memory_bytes),
                max_parallelism: Some(max_parallelism),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            None,
            limits,
        )?;
        resources.memory_origin = memory_origin;
        resources.parallelism_origin = parallelism_origin;
        Ok(resources)
    }

    /// Resolve explicit call/context declarations and preserve inherited ceilings.
    ///
    /// Supplied fields override inherited fields. New ceilings may tighten an
    /// inherited ceiling, but can never remove or increase it. Exceeding a ceiling
    /// is an error; no resource quantity is silently reduced or substituted.
    ///
    /// # Errors
    /// Rejects missing, zero, conflicting, overflowing, or unauthorized resources.
    pub fn resolve(
        request: ExecutionResourceRequest,
        inherited: Option<Self>,
        limits: Option<ExecutionResourceLimits>,
    ) -> Result<Self> {
        Allocation::validate(request, inherited, limits)?.complete()
    }

    /// Validate a description without sampling hardware or inventing a grant.
    ///
    /// # Errors
    /// Rejects invalid explicit settings, including partial over-ceiling requests.
    pub fn describe(
        request: ExecutionResourceRequest,
        inherited: Option<Self>,
        limits: Option<ExecutionResourceLimits>,
    ) -> Result<Option<Self>> {
        let declaration = Allocation::validate(request, inherited, limits)?;
        if declaration.memory.is_none() || declaration.max_parallelism.is_none() {
            return Ok(None);
        }
        declaration.complete().map(Some)
    }

    /// Fill omitted local settings lazily. The core never probes hardware.
    /// Validate explicit quantities and inherited ceilings before either probe.
    ///
    /// # Errors
    /// Rejects invalid or unauthorized declarations and missing memory estimates.
    /// Environment and platform requests require complete explicit settings.
    pub fn resolve_local(
        request: ExecutionResourceRequest,
        inherited: Option<Self>,
        limits: Option<ExecutionResourceLimits>,
        estimate_bytes: impl FnOnce() -> Result<u64>,
        available_lanes: impl FnOnce() -> usize,
    ) -> Result<Self> {
        let mut grant = Allocation::validate(request, inherited, limits)?;
        if !matches!(
            request.origin,
            ExecutionResourceOrigin::Environment | ExecutionResourceOrigin::Platform
        ) {
            if grant.memory.is_none() {
                let bytes = estimate_bytes()?;
                require_positive(Some(bytes), "automatic memory_bytes")?;
                let ceiling = grant
                    .limits
                    .and_then(ExecutionResourceLimits::memory_bytes)
                    .unwrap_or(u64::MAX);
                grant.memory = Some((bytes.min(ceiling), ExecutionResourceOrigin::Automatic));
            }
            if grant.max_parallelism.is_none() {
                let ceiling = grant
                    .limits
                    .and_then(ExecutionResourceLimits::max_parallelism)
                    .unwrap_or(usize::MAX);
                grant.max_parallelism = Some((
                    available_lanes().max(1).min(ceiling),
                    ExecutionResourceOrigin::Automatic,
                ));
            }
        }
        grant.complete()
    }

    /// Construct a complete exact-byte declaration with one explicit origin.
    ///
    /// # Errors
    /// Rejects zero memory or parallelism.
    pub fn from_bytes(
        memory_bytes: u64,
        max_parallelism: usize,
        origin: ExecutionResourceOrigin,
    ) -> Result<Self> {
        Self::resolve(
            ExecutionResourceRequest {
                memory_gb: None,
                memory_bytes: Some(memory_bytes),
                max_parallelism: Some(max_parallelism),
                origin,
            },
            None,
            None,
        )
    }

    /// Construct a complete declaration using binary GiB.
    ///
    /// # Errors
    /// Rejects zero memory/parallelism or a GiB-to-bytes overflow.
    pub fn from_gib(
        memory_gb: u64,
        max_parallelism: usize,
        origin: ExecutionResourceOrigin,
    ) -> Result<Self> {
        Self::resolve(
            ExecutionResourceRequest {
                memory_gb: Some(memory_gb),
                memory_bytes: None,
                max_parallelism: Some(max_parallelism),
                origin,
            },
            None,
            None,
        )
    }

    #[must_use]
    pub const fn memory_bytes(self) -> u64 {
        self.memory_bytes
    }

    /// Exact whole GiB when representable, without rounding a byte allocation.
    #[must_use]
    pub const fn whole_gib(self) -> Option<u64> {
        if self.memory_bytes.is_multiple_of(BYTES_PER_GIB) {
            Some(self.memory_bytes / BYTES_PER_GIB)
        } else {
            None
        }
    }

    #[must_use]
    pub const fn max_parallelism(self) -> usize {
        self.max_parallelism
    }

    #[must_use]
    pub const fn memory_origin(self) -> ExecutionResourceOrigin {
        self.memory_origin
    }

    #[must_use]
    pub const fn parallelism_origin(self) -> ExecutionResourceOrigin {
        self.parallelism_origin
    }

    #[must_use]
    pub const fn limits(self) -> Option<ExecutionResourceLimits> {
        self.limits
    }
}

/// Typed configuration-resource evidence replacing `Vec<(String, String)>` bags (`E2E-ARCH-01`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionResourcesEvidence {
    pub schema_version: String,
    pub configuration_status: String,
    pub declared_memory_bytes: String,
    pub declared_memory_gb: String,
    pub declared_max_parallelism: String,
    pub memory_origin: String,
    pub parallelism_origin: String,
    pub authorized_memory_limit_bytes: String,
    pub authorized_parallelism_limit: String,
    pub memory_gb_unit: String,
    pub allocation_semantics: String,
    pub parallelism_semantics: String,
    pub origin_scope: String,
    pub whole_process_memory_limit_enforced: String,
}

impl ExecutionResourcesEvidence {
    /// Converts this typed evidence record into prefixed key/value pairs in canonical order.
    #[must_use]
    pub fn to_fields(&self) -> Vec<(String, String)> {
        [
            ("schema_version", self.schema_version.clone()),
            ("configuration_status", self.configuration_status.clone()),
            ("declared_memory_bytes", self.declared_memory_bytes.clone()),
            ("declared_memory_gb", self.declared_memory_gb.clone()),
            (
                "declared_max_parallelism",
                self.declared_max_parallelism.clone(),
            ),
            ("memory_origin", self.memory_origin.clone()),
            ("parallelism_origin", self.parallelism_origin.clone()),
            (
                "authorized_memory_limit_bytes",
                self.authorized_memory_limit_bytes.clone(),
            ),
            (
                "authorized_parallelism_limit",
                self.authorized_parallelism_limit.clone(),
            ),
            ("memory_gb_unit", self.memory_gb_unit.clone()),
            ("allocation_semantics", self.allocation_semantics.clone()),
            ("parallelism_semantics", self.parallelism_semantics.clone()),
            ("origin_scope", self.origin_scope.clone()),
            (
                "whole_process_memory_limit_enforced",
                self.whole_process_memory_limit_enforced.clone(),
            ),
        ]
        .into_iter()
        .map(|(key, value)| (format!("execution_resource_{key}"), value))
        .collect()
    }
}

impl ExecutionResources {
    /// Captures strongly-typed configuration evidence (`E2E-ARCH-01`).
    #[must_use]
    pub fn typed_evidence(self) -> ExecutionResourcesEvidence {
        let automatic = (
            self.memory_origin == ExecutionResourceOrigin::Automatic,
            self.parallelism_origin == ExecutionResourceOrigin::Automatic,
        );
        ExecutionResourcesEvidence {
            schema_version: "shardloom.execution_resources.v1".to_string(),
            configuration_status: match automatic {
                (false, false) => "explicit_validated",
                (true, true) => "automatic_validated",
                _ => "mixed_validated",
            }
            .to_string(),
            declared_memory_bytes: self.memory_bytes.to_string(),
            declared_memory_gb: self
                .whole_gib()
                .map_or_else(|| "unavailable".to_string(), |value| value.to_string()),
            declared_max_parallelism: self.max_parallelism.to_string(),
            memory_origin: self.memory_origin.as_str().to_string(),
            parallelism_origin: self.parallelism_origin.as_str().to_string(),
            authorized_memory_limit_bytes: self
                .limits
                .and_then(ExecutionResourceLimits::memory_bytes)
                .map_or_else(|| "not_supplied".to_string(), |value| value.to_string()),
            authorized_parallelism_limit: self
                .limits
                .and_then(ExecutionResourceLimits::max_parallelism)
                .map_or_else(|| "not_supplied".to_string(), |value| value.to_string()),
            memory_gb_unit: "GiB=1073741824_bytes".to_string(),
            allocation_semantics: "permission_not_preallocated_memory_or_measured_usage"
                .to_string(),
            parallelism_semantics: "integer_execution_lane_ceiling_not_cpu_quota_or_utilization"
                .to_string(),
            origin_scope: if automatic == (false, false) {
                "caller_supplied_provenance_not_platform_authentication"
            } else {
                "local_resource_resolution_not_platform_authentication"
            }
            .to_string(),
            whole_process_memory_limit_enforced: "false".to_string(),
        }
    }

    /// Configuration evidence only: permission is not admission or measured use.
    /// Runtime reports append their actual admission, ownership and spill evidence.
    #[must_use]
    pub fn evidence_fields(self) -> Vec<(String, String)> {
        self.typed_evidence().to_fields()
    }
}

/// Validated quantities before the local runtime supplies any missing values.
struct Allocation {
    memory: Option<(u64, ExecutionResourceOrigin)>,
    max_parallelism: Option<(usize, ExecutionResourceOrigin)>,
    limits: Option<ExecutionResourceLimits>,
}

impl Allocation {
    fn validate(
        request: ExecutionResourceRequest,
        inherited: Option<ExecutionResources>,
        limits: Option<ExecutionResourceLimits>,
    ) -> Result<Self> {
        if request.memory_gb.is_some() && request.memory_bytes.is_some() {
            return Err(configuration_error(
                "supply only one of memory_gb (GiB) and memory_bytes",
            ));
        }
        require_positive(request.memory_gb, "memory_gb")?;
        require_positive(request.memory_bytes, "memory_bytes")?;
        if request.max_parallelism == Some(0) {
            return Err(configuration_error("max_parallelism must be positive"));
        }
        let supplied_memory = match request.memory_gb {
            Some(gib) => Some(gib.checked_mul(BYTES_PER_GIB).ok_or_else(|| {
                configuration_error("memory_gb exceeds the supported unsigned 64-bit byte range")
            })?),
            None => request.memory_bytes,
        };
        let memory = supplied_memory
            .map(|value| (value, request.origin))
            .or(inherited.map(|value| (value.memory_bytes, value.memory_origin)));
        let max_parallelism = request
            .max_parallelism
            .map(|value| (value, request.origin))
            .or(inherited.map(|value| (value.max_parallelism, value.parallelism_origin)));
        let limits = match (inherited.and_then(|value| value.limits), limits) {
            (Some(previous), Some(next)) => Some(previous.intersect(next)),
            (previous, next) => previous.or(next),
        };
        if let Some(ceiling) = limits {
            if memory
                .zip(ceiling.memory_bytes)
                .is_some_and(|((value, _), limit)| value > limit)
            {
                return Err(configuration_error(
                    "memory allocation exceeds the authorized memory_bytes ceiling",
                ));
            }
            if max_parallelism
                .zip(ceiling.max_parallelism)
                .is_some_and(|((value, _), limit)| value > limit)
            {
                return Err(configuration_error(
                    "max_parallelism exceeds the authorized execution-lane ceiling",
                ));
            }
        }
        Ok(Self {
            memory,
            max_parallelism,
            limits,
        })
    }

    fn complete(self) -> Result<ExecutionResources> {
        let Self {
            memory,
            max_parallelism,
            limits,
        } = self;
        let (Some((memory_bytes, memory_origin)), Some((max_parallelism, parallelism_origin))) =
            (memory, max_parallelism)
        else {
            let missing = match (memory.is_none(), max_parallelism.is_none()) {
                (true, true) => "memory_gb (or memory_bytes) and max_parallelism",
                (true, false) => "memory_gb (or memory_bytes)",
                (false, _) => "max_parallelism",
            };
            return Err(configuration_error(format!(
                "missing required execution resources: {missing}; configure a context/session or supply them on this execution call"
            )));
        };
        Ok(ExecutionResources {
            memory_bytes,
            max_parallelism,
            memory_origin,
            parallelism_origin,
            limits,
        })
    }
}

fn require_positive(value: Option<u64>, name: &str) -> Result<()> {
    if value == Some(0) {
        return Err(configuration_error(format!("{name} must be positive")));
    }
    Ok(())
}

fn configuration_error(message: impl Into<String>) -> ShardLoomError {
    ShardLoomError::new(message)
}

fn smaller<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (left, right) => left.or(right),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_estimates_only_fill_unset_fields_inside_limits() {
        use ExecutionResourceOrigin::{Automatic, ExecutionCall, Platform};
        let request = ExecutionResourceRequest::new(ExecutionCall);
        let limits = Some(ExecutionResourceLimits::new(Some(1337), Some(3)).unwrap());
        let grant =
            ExecutionResources::resolve_local(request, None, limits, || Ok(2048), || 8).unwrap();
        assert_eq!(grant.memory_bytes(), 1337);
        assert_eq!(grant.max_parallelism(), 3);
        assert_eq!(grant.memory_origin(), Automatic);
        assert_eq!(grant.parallelism_origin(), Automatic);
        assert_eq!(
            grant.typed_evidence().configuration_status,
            "automatic_validated"
        );
        assert_eq!(grant.typed_evidence().memory_origin, "automatic");
        assert_eq!(grant.limits(), limits);
        let bytes = ExecutionResourceRequest {
            memory_bytes: Some(101),
            ..request
        };
        let manual =
            ExecutionResources::resolve_local(bytes, None, limits, || unreachable!(), || 11)
                .unwrap();
        assert_eq!(
            (manual.memory_bytes(), manual.memory_origin()),
            (101, ExecutionCall)
        );
        assert_eq!(
            (manual.max_parallelism(), manual.parallelism_origin()),
            (3, Automatic)
        );
        assert_eq!(
            manual.typed_evidence().configuration_status,
            "mixed_validated"
        );
        let lanes = ExecutionResourceRequest {
            max_parallelism: Some(1),
            ..request
        };
        let from_host =
            ExecutionResources::resolve_local(lanes, None, limits, || Ok(99), || unreachable!())
                .unwrap();
        assert_eq!(
            (from_host.memory_bytes(), from_host.memory_origin()),
            (99, Automatic)
        );
        assert_eq!(
            (from_host.max_parallelism(), from_host.parallelism_origin()),
            (1, ExecutionCall)
        );

        let configured = ExecutionResources::from_bytes(55, 2, Platform).unwrap();
        let inherited = ExecutionResources::resolve_local(
            lanes,
            Some(configured),
            limits,
            || unreachable!(),
            || unreachable!(),
        )
        .unwrap();
        assert_eq!(
            (inherited.memory_bytes(), inherited.memory_origin()),
            (55, Platform)
        );
        assert_eq!(
            inherited.typed_evidence().configuration_status,
            "explicit_validated"
        );
        let explicit = ExecutionResourceRequest {
            max_parallelism: Some(2),
            ..bytes
        };
        assert_eq!(
            ExecutionResources::resolve_local(
                explicit,
                None,
                limits,
                || unreachable!(),
                || unreachable!()
            )
            .unwrap(),
            ExecutionResources::resolve(explicit, None, limits).unwrap()
        );
    }

    #[test]
    fn automatic_sizing_does_not_repair_invalid_or_managed_requests() {
        let request = ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall);
        let limits = Some(ExecutionResourceLimits::new(Some(999), Some(3)).unwrap());
        for invalid in [
            ExecutionResourceRequest {
                memory_bytes: Some(1000),
                ..request
            },
            ExecutionResourceRequest {
                max_parallelism: Some(4),
                ..request
            },
            ExecutionResourceRequest {
                memory_bytes: Some(0),
                ..request
            },
            ExecutionResourceRequest {
                memory_gb: Some(u64::MAX),
                ..request
            },
            ExecutionResourceRequest {
                max_parallelism: Some(0),
                ..request
            },
            ExecutionResourceRequest {
                memory_bytes: Some(20),
                memory_gb: Some(1),
                ..request
            },
            ExecutionResourceRequest::new(ExecutionResourceOrigin::Platform),
            ExecutionResourceRequest::new(ExecutionResourceOrigin::Environment),
        ] {
            assert!(
                ExecutionResources::resolve_local(
                    invalid,
                    None,
                    limits,
                    || unreachable!(),
                    || unreachable!()
                )
                .is_err()
            );
        }
        assert!(
            ExecutionResources::resolve_local(request, None, limits, || Ok(0), || unreachable!())
                .is_err()
        );
        assert!(
            ExecutionResources::resolve_local(
                request,
                None,
                limits,
                || Err(configuration_error("probe failed")),
                || unreachable!()
            )
            .is_err()
        );
        assert!("automatic".parse::<ExecutionResourceOrigin>().is_err());
    }
    use crate::DiagnosticCode;

    #[test]
    fn missing_fields_never_receive_numeric_defaults() {
        for request in [
            ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall),
            ExecutionResourceRequest {
                memory_gb: Some(16),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::Context)
            },
            ExecutionResourceRequest {
                max_parallelism: Some(8),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::Session)
            },
        ] {
            let error = ExecutionResources::resolve(request, None, None).unwrap_err();
            assert_eq!(
                error.to_diagnostic().code,
                DiagnosticCode::ConfigurationError
            );
            assert!(
                error
                    .message()
                    .contains("missing required execution resources")
            );
            assert!(!error.to_diagnostic().fallback.attempted);
        }
    }

    #[test]
    fn exact_bytes_and_gib_units_preserve_the_declared_allocation() {
        let bytes =
            ExecutionResources::from_bytes(1_500_000_001, 3, ExecutionResourceOrigin::Platform)
                .unwrap();
        assert_eq!(bytes.memory_bytes(), 1_500_000_001);
        assert_eq!(bytes.whole_gib(), None);
        assert_eq!(bytes.max_parallelism(), 3);
        let gib = ExecutionResources::from_gib(16, 8, ExecutionResourceOrigin::Context).unwrap();
        assert_eq!(gib.memory_bytes(), 17_179_869_184);
        assert_eq!(gib.whole_gib(), Some(16));
        assert!(
            ExecutionResources::from_gib(
                u64::MAX / BYTES_PER_GIB,
                1,
                ExecutionResourceOrigin::ExecutionCall
            )
            .is_ok()
        );
        assert!(
            ExecutionResources::from_gib(
                u64::MAX / BYTES_PER_GIB + 1,
                1,
                ExecutionResourceOrigin::ExecutionCall
            )
            .is_err()
        );
    }

    #[test]
    fn invalid_override_cannot_fall_back_to_valid_inheritance() {
        let inherited =
            ExecutionResources::from_gib(16, 8, ExecutionResourceOrigin::Context).unwrap();
        for request in [
            ExecutionResourceRequest {
                memory_gb: Some(0),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            ExecutionResourceRequest {
                memory_bytes: Some(0),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            ExecutionResourceRequest {
                max_parallelism: Some(0),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            ExecutionResourceRequest {
                memory_gb: Some(u64::MAX),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            ExecutionResourceRequest {
                memory_gb: Some(1),
                memory_bytes: Some(BYTES_PER_GIB),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
        ] {
            assert!(ExecutionResources::resolve(request, Some(inherited), None).is_err());
        }
    }

    #[test]
    fn partial_overrides_keep_the_other_fields_origin() {
        let inherited =
            ExecutionResources::from_gib(16, 8, ExecutionResourceOrigin::Context).unwrap();
        let overridden = ExecutionResources::resolve(
            ExecutionResourceRequest {
                max_parallelism: Some(4),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            Some(inherited),
            None,
        )
        .unwrap();
        assert_eq!(overridden.memory_bytes(), inherited.memory_bytes());
        assert_eq!(overridden.max_parallelism(), 4);
        assert_eq!(overridden.memory_origin(), ExecutionResourceOrigin::Context);
        assert_eq!(
            overridden.parallelism_origin(),
            ExecutionResourceOrigin::ExecutionCall
        );
        let unchanged = ExecutionResources::resolve(
            ExecutionResourceRequest::new(ExecutionResourceOrigin::Session),
            Some(overridden),
            None,
        )
        .unwrap();
        assert_eq!(unchanged, overridden);
    }

    #[test]
    fn inherited_ceilings_cannot_be_removed_or_weakened() {
        let limits = ExecutionResourceLimits::new(Some(2 * BYTES_PER_GIB), Some(4)).unwrap();
        let inherited = ExecutionResources::resolve(
            ExecutionResourceRequest {
                memory_gb: Some(1),
                memory_bytes: None,
                max_parallelism: Some(2),
                origin: ExecutionResourceOrigin::Platform,
            },
            None,
            Some(limits),
        )
        .unwrap();
        for next_limits in [
            None,
            Some(ExecutionResourceLimits::new(None, None).unwrap()),
            Some(ExecutionResourceLimits::new(Some(9 * BYTES_PER_GIB), Some(12)).unwrap()),
        ] {
            for request in [
                ExecutionResourceRequest {
                    memory_gb: Some(3),
                    ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
                },
                ExecutionResourceRequest {
                    max_parallelism: Some(5),
                    ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
                },
            ] {
                assert!(
                    ExecutionResources::resolve(request, Some(inherited), next_limits).is_err()
                );
            }
        }
        let exact = ExecutionResources::resolve(
            ExecutionResourceRequest {
                memory_bytes: Some(2 * BYTES_PER_GIB),
                max_parallelism: Some(4),
                ..ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall)
            },
            Some(inherited),
            None,
        )
        .unwrap();
        assert_eq!(exact.limits(), Some(limits));
        assert!(
            ExecutionResources::resolve(
                ExecutionResourceRequest::new(ExecutionResourceOrigin::Session),
                Some(exact),
                Some(ExecutionResourceLimits::new(Some(BYTES_PER_GIB), None).unwrap())
            )
            .is_err()
        );
        assert!(ExecutionResourceLimits::new(Some(0), None).is_err());
        assert!(ExecutionResourceLimits::new(None, Some(0)).is_err());
    }

    #[test]
    fn execution_resources_typed_evidence_preserves_canonical_keys() {
        let mut req = ExecutionResourceRequest::new(ExecutionResourceOrigin::ExecutionCall);
        req.memory_gb = Some(8);
        req.max_parallelism = Some(4);
        let resources = ExecutionResources::resolve(req, None, None).expect("resolved");
        let evidence = resources.typed_evidence();
        let fields = resources.evidence_fields();

        assert_eq!(evidence.declared_memory_gb, "8");
        assert_eq!(evidence.declared_max_parallelism, "4");
        assert_eq!(fields.len(), 14);
        assert_eq!(
            fields[0],
            (
                "execution_resource_schema_version".to_string(),
                "shardloom.execution_resources.v1".to_string()
            )
        );
        assert_eq!(fields, evidence.to_fields());
    }
}

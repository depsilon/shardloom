//! Provider progress when actual aggregate-worker admission declines.
//! Drivers share the existing runtime and are joined before its scan returns.

use super::{LocalVortexRuntime, bounded_local_vortex_worker_count};
use shardloom_core::Result;
use vortex::io::runtime::BlockingRuntime;

/// Only one owner can spend the scan's background grant. The retained
/// binding owns no runtime resources. Execution lends them for one scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AggregateCpu<Workers = ()> {
    /// The runtime is already driven, or a replay is borrowing its drivers.
    Resident,
    /// Start provider progress only if the scan needs input.
    OnDemand,
    /// Try native workers first. They may hand the grant back to the provider.
    Workers(Workers),
}

pub(super) type ScanCpu<'a> = AggregateCpu<(
    &'a shardloom_exec::live_memory::LiveMemoryPool,
    Option<&'a std::sync::Arc<shardloom_exec::compute_pool::ComputePool>>,
)>;

#[cfg(unix)]
impl AggregateCpu {
    pub(super) fn for_scan<'a>(
        self,
        memory: &'a shardloom_exec::live_memory::LiveMemoryPool,
        pool: Option<&'a std::sync::Arc<shardloom_exec::compute_pool::ComputePool>>,
    ) -> ScanCpu<'a> {
        match self {
            Self::Resident => ScanCpu::Resident,
            Self::OnDemand => ScanCpu::OnDemand,
            Self::Workers(()) => ScanCpu::Workers((memory, pool)),
        }
    }
}

pub(super) trait AggregateScanRuntime: BlockingRuntime {
    type ProviderDrivers;

    /// Call after aggregate admission declines/retires, or for the dictionary
    /// preparation family's explicit shared CPU grant (one driver plus its
    /// caller/worker pair). A runtime already driven by a resident
    /// provider pool must never receive `worker_memory` at the scan entrypoint.
    fn provider_drivers(&self, requested: usize) -> Result<(Self::ProviderDrivers, usize)>;
}

#[cfg(not(target_arch = "wasm32"))]
impl AggregateScanRuntime for vortex::io::runtime::current::CurrentThreadRuntime {
    type ProviderDrivers = crate::resident_worker_group::ResidentWorkerGroup;

    fn provider_drivers(&self, requested: usize) -> Result<(Self::ProviderDrivers, usize)> {
        let count = bounded_local_vortex_worker_count(requested);
        let guard = crate::resident_worker_group::ResidentWorkerGroup::new(self, count)
            .map_err(super::vortex_error)?;
        Ok((guard, count))
    }
}

impl AggregateScanRuntime for LocalVortexRuntime {
    type ProviderDrivers = ();

    fn provider_drivers(&self, requested: usize) -> Result<(Self::ProviderDrivers, usize)> {
        // This cross-platform legacy runtime already owns its provider pool.
        let count = match self {
            Self::Single(_) | Self::Shared(_) => 0,
            Self::Current { .. } => bounded_local_vortex_worker_count(requested),
        };
        Ok(((), count))
    }
}

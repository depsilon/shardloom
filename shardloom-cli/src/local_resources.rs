//! Local capacity detection. Only execution with an omitted value can reach a probe.

use shardloom_core::{
    ExecutionResourceLimits, ExecutionResourceRequest, ExecutionResources, Result, ShardLoomError,
};
use sysinfo::{MemoryRefreshKind, System};

/// Finish a local allocation once, before opening the source or starting workers.
/// Explicit settings and the strict environment loader never need a host probe.
///
/// # Errors
/// Rejects invalid or unauthorized declarations and unknown memory capacity.
pub fn resolve_local_resources(
    request: ExecutionResourceRequest,
    configured: Option<ExecutionResources>,
    limits: Option<ExecutionResourceLimits>,
) -> Result<ExecutionResources> {
    ExecutionResources::resolve_local(request, configured, limits, available_budget, || {
        std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
    })
}

fn available_budget() -> Result<u64> {
    memory_budget(System::new())
}

fn memory_budget(probe: std::result::Result<System, sysinfo::Error>) -> Result<u64> {
    let mut system = probe.map_err(|_| {
        ShardLoomError::new(
            "automatic local memory sizing is unavailable; supply memory_gb or memory_bytes explicitly".to_owned(),
        )
    })?;
    system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
    let group = process_group(&mut system).map(|group| (group.total_memory, group.free_memory));
    budget(system.total_memory(), system.available_memory(), group)
}

// A service can run inside a tighter subgroup than the mount's root. Inspect
// only the current process, without enumerating threads or loading user data.
fn process_group(system: &mut System) -> Option<sysinfo::CGroupLimits> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let pid = sysinfo::Pid::from_u32(std::process::id());
    system.refresh_processes_specifics(
        sysinfo::ProcessesToUpdate::Some(&[pid]),
        false,
        sysinfo::ProcessRefreshKind::nothing().without_tasks(),
    );
    system
        .process(pid)
        .and_then(sysinfo::Process::cgroup_limits)
        .or_else(|| system.cgroup_limits())
}

fn budget(total: u64, available: u64, group: Option<(u64, u64)>) -> Result<u64> {
    // Leave room for the interpreter, results, providers and other users.
    // Neither swap nor a guessed minimum can raise a real headroom limit.
    let mut remaining = total.min(available);
    if let Some((capacity, free)) = group {
        remaining = remaining.min(capacity).min(free);
    }
    let bytes = remaining / 2;
    if bytes == 0 {
        return Err(ShardLoomError::new(
            "automatic local memory sizing found no available memory budget; supply memory_gb or memory_bytes explicitly".to_owned(),
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn sizing_reads_the_current_process_even_in_a_nested_group() {
        let mut system = System::new().expect("Linux resource probe");
        system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
        let group = process_group(&mut system);
        let pid = sysinfo::Pid::from_u32(std::process::id());
        let process = system.process(pid).expect("current process");
        if let Some(actual) = process.cgroup_limits() {
            assert_eq!(group.unwrap().total_memory, actual.total_memory);
        }
    }

    #[test]
    fn failed_memory_probe_requests_an_explicit_budget() {
        let error = memory_budget(Err(sysinfo::Error::Unsupported)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("supply memory_gb or memory_bytes explicitly")
        );
    }

    #[test]
    fn headroom_respects_host_group_and_exact_bytes_without_a_floor() {
        assert_eq!(budget(1001, 1200, None).unwrap(), 500);
        assert_eq!(budget(1001, 691, None).unwrap(), 345);
        assert_eq!(budget(1001, 691, Some((400, 99))).unwrap(), 49);
        assert_eq!(budget(1001, 691, Some((25, 99))).unwrap(), 12);
        assert_eq!(budget(1001, 691, Some((900, 899))).unwrap(), 345);
        assert_eq!(budget(u64::MAX, u64::MAX, None).unwrap(), u64::MAX / 2);
        assert!(budget(0, 1000, None).is_err());
        assert!(budget(1000, 0, None).is_err());
        assert!(budget(1000, 1000, Some((100, 1))).is_err());
    }
}

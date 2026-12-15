//! Resolve data from the checkout running this test binary.

pub fn vortex(name: &str) -> std::path::PathBuf {
    std::env::current_dir()
        .expect("Cargo package directory")
        .parent()
        .expect("workspace root")
        .join("shardloom-vortex/tests/fixtures")
        .join(name)
}

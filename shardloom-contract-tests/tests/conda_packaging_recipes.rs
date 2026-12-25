const README: &str = include_str!("../../packaging/conda/README.md");
const NATIVE_SMOKE: &str = include_str!("../../packaging/conda/shardloom-native/run_test.py");
const NATIVE_RECIPE: &str = include_str!("../../packaging/conda/shardloom-native/meta.yaml");
const CLI_RECIPE: &str = include_str!("../../packaging/conda/shardloom-cli/meta.yaml");
const PYTHON_RECIPE: &str = include_str!("../../packaging/conda/shardloom-python/meta.yaml");
const META_RECIPE: &str = include_str!("../../packaging/conda/shardloom/meta.yaml");

fn requirement_like_lines(recipe: &str) -> Vec<&str> {
    recipe
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("- "))
        .collect()
}

#[test]
fn conda_recipes_follow_the_workspace_version() {
    let version = format!(r#"{{% set version = "{}" %}}"#, env!("CARGO_PKG_VERSION"));
    for recipe in [NATIVE_RECIPE, CLI_RECIPE, PYTHON_RECIPE, META_RECIPE] {
        assert_eq!(recipe.lines().next(), Some(version.as_str()));
        assert!(recipe.contains("version: {{ version }}"));
    }
}

#[test]
fn conda_packaging_scaffold_declares_three_package_split() {
    assert!(README.contains("shardloom-cli"));
    assert!(README.contains("shardloom-python"));
    assert!(README.contains("shardloom"));
    assert!(README.contains("shardloom.conda_build_install_certification.v1"));
    assert!(README.contains("tagged archive, source"));
    assert!(README.contains("No package publication is authorized"));

    assert!(CLI_RECIPE.contains("name: shardloom-cli"));
    assert!(PYTHON_RECIPE.contains("name: shardloom-python"));
    assert!(META_RECIPE.contains("name: shardloom"));
    assert!(PYTHON_RECIPE.contains("noarch: python"));
    assert!(META_RECIPE.contains("noarch: generic"));
}

#[test]
fn conda_cli_recipe_builds_platform_binary_without_fallback_dependencies() {
    assert!(CLI_RECIPE.contains("cargo auditable install"));
    assert!(CLI_RECIPE.contains("--locked --no-track --bins"));
    assert!(CLI_RECIPE.contains("cargo-bundle-licenses"));
    assert_eq!(
        CLI_RECIPE
            .matches("--path shardloom-cli --features release-user-surfaces")
            .count(),
        2
    );
    assert!(CLI_RECIPE.contains("shardloom status --format json"));

    for line in requirement_like_lines(CLI_RECIPE) {
        assert!(!line.contains("spark"));
        assert!(!line.contains("datafusion"));
        assert!(!line.contains("duckdb"));
        assert!(!line.contains("polars"));
        assert!(!line.contains("pandas"));
        assert!(!line.contains("dask"));
        assert!(!line.contains("velox"));
    }
}

#[test]
fn conda_python_recipe_stays_noarch_and_import_only() {
    assert!(PYTHON_RECIPE.contains("{{ PYTHON }} -m pip install ./python"));
    assert!(PYTHON_RECIPE.contains("imports:"));
    assert!(PYTHON_RECIPE.contains("- shardloom"));
    assert!(PYTHON_RECIPE.contains("ShardLoomClient.from_env()"));
    assert!(!PYTHON_RECIPE.contains("smoke_check()"));

    for line in requirement_like_lines(PYTHON_RECIPE) {
        assert!(!line.contains("spark"));
        assert!(!line.contains("datafusion"));
        assert!(!line.contains("duckdb"));
        assert!(!line.contains("polars"));
        assert!(!line.contains("pandas"));
        assert!(!line.contains("dask"));
        assert!(!line.contains("velox"));
    }
}

#[test]
fn conda_metapackage_depends_only_on_cli_and_python_wrapper() {
    assert!(META_RECIPE.contains("- shardloom-cli =={{ version }}"));
    assert!(META_RECIPE.contains("- shardloom-python =={{ version }}"));
    assert!(META_RECIPE.contains("smoke_check().fallback_attempted is False"));
    assert!(META_RECIPE.contains("transport='subprocess'"));

    for line in requirement_like_lines(META_RECIPE) {
        if line.starts_with("- shardloom") || line.starts_with("- python -c") {
            continue;
        }
        assert!(!line.contains("spark"));
        assert!(!line.contains("datafusion"));
        assert!(!line.contains("duckdb"));
        assert!(!line.contains("polars"));
        assert!(!line.contains("pandas"));
        assert!(!line.contains("dask"));
        assert!(!line.contains("velox"));
    }
}

#[test]
fn conda_native_recipe_builds_platform_native_package_without_fallback_dependencies() {
    assert!(README.contains("shardloom-native"));
    assert!(README.contains("--no-anaconda-upload"));
    assert!(README.contains("packaging/conda/variants.yaml"));
    assert!(PYTHON_RECIPE.contains("- shardloom-native <0.0a0"));
    assert!(NATIVE_RECIPE.contains("- shardloom-python <0.0a0"));
    assert!(NATIVE_RECIPE.contains("name: shardloom-native"));
    assert!(!NATIVE_RECIPE.contains("noarch:"));
    assert!(NATIVE_RECIPE.contains("build_native_python.py"));
    assert!(NATIVE_RECIPE.contains("stage_native_python_package.py"));
    assert!(NATIVE_RECIPE.contains("cargo auditable build"));
    assert!(NATIVE_RECIPE.contains("cargo-bundle-licenses"));
    assert!(NATIVE_RECIPE.contains("- shardloom._native"));
    assert!(NATIVE_RECIPE.contains("- shardloom.foundry"));
    assert!(NATIVE_RECIPE.contains("skip: true  # [win]"));
    assert!(NATIVE_RECIPE.contains("python_version_independent: true"));
    assert!(NATIVE_RECIPE.contains("- python-abi3"));
    assert!(NATIVE_RECIPE.contains("- shardloom-python <0.0a0"));
    for recipe in [NATIVE_RECIPE, CLI_RECIPE] {
        assert!(recipe.contains("cargo fetch --locked"));
        assert!(recipe.contains("CARGO_NET_OFFLINE=true"));
    }
    assert!(NATIVE_RECIPE.contains("${CARGO_TARGET_DIR}/${CARGO_BUILD_TARGET}/release/shardloom"));
    assert!(NATIVE_SMOKE.contains("_native.__version__ == sl.__version__"));
    assert!(NATIVE_SMOKE.contains("client.binary_command()"));
    assert!(NATIVE_SMOKE.contains("execute_foundry_transform("));
    assert!(NATIVE_SMOKE.contains("pq.read_table(dest.path_for_write_table)"));

    for line in requirement_like_lines(NATIVE_RECIPE) {
        if line.starts_with("- shardloom") || line.starts_with("- python") {
            continue;
        }
        assert!(!line.contains("spark"));
        assert!(!line.contains("datafusion"));
        assert!(!line.contains("duckdb"));
        assert!(!line.contains("polars"));
        assert!(!line.contains("pandas"));
        assert!(!line.contains("dask"));
        assert!(!line.contains("velox"));
    }
}

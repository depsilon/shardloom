// SPDX-License-Identifier: Apache-2.0

use std::{env, fs, path::PathBuf};

fn main() {
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR is set by Cargo"));
    let workspace_manifest = manifest_dir
        .parent()
        .expect("shardloom-vortex lives under the workspace root")
        .join("Cargo.toml");
    println!("cargo:rerun-if-changed={}", workspace_manifest.display());

    let workspace_manifest_text = fs::read_to_string(&workspace_manifest)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", workspace_manifest.display()));
    let vortex_version = workspace_dependency_version(&workspace_manifest_text, "vortex")
        .unwrap_or_else(|| {
            panic!(
                "{} is missing [workspace.dependencies] vortex version",
                workspace_manifest.display()
            )
        });
    println!("cargo:rustc-env=SHARDLOOM_UPSTREAM_VORTEX_PROVIDER_VERSION={vortex_version}");

    // Relational certificates describe the linked adapter family. Keep the
    // version components tied to the exact pins even for compatibility reads.
    let local_manifest = manifest_dir.join("Cargo.toml");
    println!("cargo:rerun-if-changed={}", local_manifest.display());
    let local = fs::read_to_string(&local_manifest)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", local_manifest.display()));
    for (name, pin) in [
        ("VORTEX", Some(vortex_version)),
        (
            "ARROW",
            workspace_dependency_version(&workspace_manifest_text, "arrow-array"),
        ),
        (
            "PARQUET",
            workspace_dependency_version(&workspace_manifest_text, "parquet"),
        ),
        (
            "ORC",
            dependency_in_section(&local, "dependencies", "orc-rust"),
        ),
    ] {
        let version = pin
            .as_deref()
            .and_then(|value| value.strip_prefix('='))
            .filter(|version| {
                version.split('.').count() == 3
                    && version
                        .split('.')
                        .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
            })
            .unwrap_or_else(|| panic!("the {name} adapter requires an exact version pin"));
        if name == "ARROW" {
            // Keep the dotted version for durable identities and ADBC metadata.
            println!("cargo:rustc-env=SHARDLOOM_UPSTREAM_ARROW_PROVIDER_VERSION={version}");
        }
        println!(
            "cargo:rustc-env=SHARDLOOM_{name}_ADAPTER_VERSION={}",
            version.replace('.', "_")
        );
    }
}

fn workspace_dependency_version(manifest: &str, dependency: &str) -> Option<String> {
    dependency_in_section(manifest, "workspace.dependencies", dependency)
}

fn dependency_in_section(manifest: &str, expected: &str, dependency: &str) -> Option<String> {
    let mut section = "";
    for line in manifest.lines() {
        let stripped = line.split('#').next().unwrap_or("").trim();
        if stripped.starts_with('[') && stripped.ends_with(']') {
            section = stripped.trim_matches(['[', ']']);
            continue;
        }
        if section != expected {
            continue;
        }
        let Some((key, raw_value)) = stripped.split_once('=') else {
            continue;
        };
        if key.trim() != dependency {
            continue;
        }
        return dependency_version(raw_value.trim());
    }
    None
}

fn dependency_version(raw_value: &str) -> Option<String> {
    if raw_value.starts_with('"') {
        return quoted_value(raw_value);
    }
    let version_index = raw_value.find("version")?;
    quoted_value(&raw_value[version_index..])
}

fn quoted_value(raw_value: &str) -> Option<String> {
    let start = raw_value.find('"')? + 1;
    let rest = &raw_value[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

<!-- SPDX-License-Identifier: Apache-2.0 -->

# CLI allocator dependency review

## December 27 intake

[PR #1957](https://github.com/depsilon/shardloom/pull/1957) moves the Rust wrapper
from `mimalloc` 0.1.52 to 3.7.3 and `libmimalloc-sys` from 0.1.49 to 3.7.3.
Both manifests now identify the Microsoft project. Both declare Rust 1.65
and MIT. Cargo verifies the archives against the checksums in the workspace
lockfile. The new pair also uses the existing `rustversion` build dependency.

The wrapper archive points to the upstream license but omits its text.
The [tagged MIT license](https://github.com/microsoft/mimalloc/blob/v3.7.3/LICENSE)
matches `mimalloc/LICENSE` in the locked FFI archive byte for byte.
The [notice inventory](../../python/THIRD_PARTY_LICENSES/manifest.json) records
the tagged URL for the wrapper and the archive path for the FFI crate.
Both records refer to the same bundled text.

## Isolation and validation

[RFC 0048](../rfcs/0048-cli-global-allocator-mimalloc.md) limits the allocator
to the [CLI binary](../../shardloom-cli/src/main.rs). The optional
`cli-mimalloc` feature retains `default-features = false`. The default
binary, Python extension and workspace libraries select no new allocator.
No C allocator override or new execution provider is enabled.

Check the default tree and the opt-in binary independently.

```sh
cargo tree --locked -p shardloom-cli -e features
cargo tree --locked -p shardloom-cli --features cli-mimalloc -e features -i mimalloc
cargo clippy --locked -p shardloom-cli --features cli-mimalloc --all-targets -- -D warnings
cargo run --locked -p shardloom-cli --features cli-mimalloc --bin shardloom -- --version
python3 scripts/check_python_license_bundle.py
```

Changing the default would still require the paired Full43 performance,
memory, system CPU and page fault checks in RFC 0048. This update keeps
that decision separate.

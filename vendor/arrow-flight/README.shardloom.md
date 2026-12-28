# ShardLoom Arrow Flight transport dependency

Arrow Flight 60.2.0 is an Apache-2.0 library. Its published manifest pins
tonic 0.14.9 exactly. That prevents Cargo from resolving the workspace
transport update to 0.14.11. The normalized local manifest uses the same
exact tonic version as the workspace. The generated service code and
tonic-prost 0.14.9 stay unchanged. The [upstream discussion](https://github.com/apache/arrow-rs/pull/12860)
covers patch compatibility in subsequent releases. Recheck the pin at the
next coordinated provider refresh and remove this patch once the published
manifest accepts the reviewed transport.

The patch is unpublished. The workspace and standalone lockfiles own
dependency resolution. The server examples and their sample TLS materials
are omitted together with their example targets. All library sources
match the checked registry archive. In tests/encode_decode.rs the dense
union misalignment test checks the precise error returned by the patched
IPC reader. It rejects a misaligned buffer before constructing a scalar
buffer. A panic now fails that test. The LICENSE and NOTICE aliases are
byte-identical to the original text files. See [the inventory](upstream-provenance.json)
for the archive checksum and exact member list.

Only the explicit native transport feature enables Flight. It carries data
between admitted endpoints. Query planning and execution remain in ShardLoom.

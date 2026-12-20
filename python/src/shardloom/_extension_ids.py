# SPDX-License-Identifier: Apache-2.0
"""Wire identities used by input, result and batch schemas before loading codecs."""

EMBEDDING_ID = "shardloom.embedding.v1"
FIXED_TENSOR_ID = "shardloom.fixed_shape_tensor.v1"
VARIABLE_TENSOR_ID = "shardloom.variable_shape_tensor.v1"
BINARY_OBJECT_ID = "shardloom.binary-object.v1"
BINARY_OBJECT_METADATA = b'{"version":1}'

VECTOR_KINDS = frozenset({"sparse_vector", "quantized_vector"})
VECTOR_IDS = {kind: f"shardloom.{kind}.v1" for kind in VECTOR_KINDS}
SPATIAL_KINDS = frozenset({"point", "linestring", "polygon"})
SPATIAL_IDS = {kind: "geoarrow." + kind for kind in SPATIAL_KINDS}

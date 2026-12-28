// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom to intern schemas with iterative, ordered child continuations.

//! Native schema writing with borrowed parent continuations. Builder actions
//! retain their original order, including names before children and extension
//! metadata after storage. This does not change physical read verification.

use flatbuffers::{FlatBufferBuilder, UOffsetT, UnionWIPOffset, WIPOffset};
use itertools::Itertools;
use std::hash::{BuildHasher, Hasher};
use vortex_error::{VortexExpect, VortexResult};
use vortex_utils::aliases::DefaultHashBuilder;
use vortex_utils::aliases::hash_map::HashMap;
use vortex_utils::aliases::hash_map::HashTable;

use crate::dtype::extension::ExtDTypeRef;
use crate::dtype::{
    DType, DecimalDType, FieldDType, FieldNames, MapDType, Nullability, PType, flatbuffers as fb,
};

type Offset<'fb> = WIPOffset<fb::DType<'fb>>;

enum Parent<'a> {
    List(Nullability),
    FixedSizeList(u32, Nullability),
    MapKey(&'a MapDType, Nullability),
    MapValue(&'a MapDType, Nullability, UOffsetT),
    Fields {
        dtype: &'a DType,
        names: UOffsetT,
        remaining: &'a [FieldDType],
        offsets: Vec<UOffsetT>,
    },
    Extension(&'a ExtDTypeRef, UOffsetT),
}

fn field<'a>(dtype: &DType, value: &'a FieldDType) -> &'a DType {
    value.value_ref().vortex_expect(match dtype {
        DType::Struct(..) => "field DType must be valid",
        DType::Union(..) => "variant DType must be valid",
        _ => unreachable!("only field-bearing schema frames use this helper"),
    })
}

/// A `DType` table, identified by the offsets of its already interned children.
#[derive(PartialEq, Eq, Hash)]
enum DTypeKey {
    Null,
    Bool(Nullability),
    Primitive(PType, Nullability),
    Decimal(DecimalDType, Nullability),
    Utf8(Nullability),
    Binary(Nullability),
    FixedSizeBinary(u32, Nullability),
    List(UOffsetT, Nullability),
    FixedSizeList(UOffsetT, u32, Nullability),
    Map(UOffsetT, UOffsetT, bool, Nullability),
    Struct(UOffsetT, UOffsetT, Nullability),
    Union(UOffsetT, UOffsetT, UOffsetT, Nullability),
    Variant(Nullability),
    Extension(UOffsetT, UOffsetT, UOffsetT),
}

/// Writes every distinct `DType` table, string and vector once per builder.
///
/// Children are interned before their parent, so equal subtrees have equal offsets and each key
/// hashes in time proportional to its own fan-out.
///
/// Strings and offset vectors are keyed only by their offset and compared against the bytes
/// already in the builder, so the tables hold 4 bytes per entry instead of an owned copy.
/// A hash collision costs one extra comparison: entries are reused only on byte equality, so the
/// output never depends on hash values or the random seed.
#[derive(Default)]
struct Interner {
    dtypes: HashMap<DTypeKey, UOffsetT>,
    hasher: DefaultHashBuilder,
    strings: HashTable<UOffsetT>,
    offset_vectors: HashTable<UOffsetT>,
    byte_vectors: HashMap<Vec<u8>, UOffsetT>,
}

impl Interner {
    fn table(&mut self, fbb: &mut FlatBufferBuilder<'_>, key: DTypeKey) -> UOffsetT {
        if let Some(&offset) = self.dtypes.get(&key) {
            return offset;
        }
        let offset = write_dtype_table(fbb, &key).value();
        self.dtypes.insert(key, offset);
        offset
    }

    fn fields(
        &mut self,
        fbb: &mut FlatBufferBuilder<'_>,
        dtype: &DType,
        names: UOffsetT,
        offsets: Vec<UOffsetT>,
    ) -> DTypeKey {
        let children = self.write_offsets(fbb, offsets);
        match dtype {
            DType::Struct(_, n) => DTypeKey::Struct(names, children, *n),
            DType::Union(variants, n) => DTypeKey::Union(
                names,
                children,
                self.write_bytes(fbb, variants.type_ids()),
                *n,
            ),
            _ => unreachable!("only struct and union nodes collect fields"),
        }
    }

    fn write_names(&mut self, fbb: &mut FlatBufferBuilder<'_>, names: &FieldNames) -> UOffsetT {
        let offsets = names
            .iter()
            .map(|name| self.write_string(fbb, name.as_ref()))
            .collect_vec();
        self.write_offsets(fbb, offsets)
    }

    fn write_string(&mut self, fbb: &mut FlatBufferBuilder<'_>, s: &str) -> UOffsetT {
        let hash = self.hasher.hash_one(s.as_bytes());
        let written = fbb.unfinished_data();
        if let Some(&offset) = self
            .strings
            .find(hash, |&o| written_string(written, o) == s.as_bytes())
        {
            return offset;
        }
        let offset = fbb.create_string(s).value();
        let written = fbb.unfinished_data();
        let hasher = &self.hasher;
        self.strings.insert_unique(hash, offset, |&o| {
            hasher.hash_one(written_string(written, o))
        });
        offset
    }

    fn write_offsets(
        &mut self,
        fbb: &mut FlatBufferBuilder<'_>,
        offsets: Vec<UOffsetT>,
    ) -> UOffsetT {
        let hash = hash_offsets(&self.hasher, offsets.iter().copied());
        let written = fbb.unfinished_data();
        if let Some(&offset) = self.offset_vectors.find(hash, |&o| {
            written_offsets(written, o).eq(offsets.iter().copied())
        }) {
            return offset;
        }
        // The wire format of an offset vector does not depend on the type it points to.
        let typed = offsets
            .iter()
            .map(|&o| WIPOffset::<UnionWIPOffset>::new(o))
            .collect_vec();
        let offset = fbb.create_vector(&typed).value();
        let written = fbb.unfinished_data();
        let hasher = &self.hasher;
        self.offset_vectors.insert_unique(hash, offset, |&o| {
            hash_offsets(hasher, written_offsets(written, o))
        });
        offset
    }

    fn write_bytes(&mut self, fbb: &mut FlatBufferBuilder<'_>, bytes: &[u8]) -> UOffsetT {
        if let Some(&offset) = self.byte_vectors.get(bytes) {
            return offset;
        }
        let offset = fbb.create_vector(bytes).value();
        self.byte_vectors.insert(bytes.to_vec(), offset);
        offset
    }
}

fn hash_offsets(hasher: &DefaultHashBuilder, offsets: impl Iterator<Item = UOffsetT>) -> u64 {
    let mut state = hasher.build_hasher();
    let mut len = 0usize;
    for offset in offsets {
        state.write_u32(offset);
        len += 1;
    }
    state.write_usize(len);
    state.finish()
}

// The helpers below read what the builder already wrote. They rely on:
// - the FlatBuffers wire format: strings and vectors are a little-endian u32 length followed by
//   the data, and vector elements are u32 offsets relative to their own position;
// - `WIPOffset::value` counting back from the end of the in-progress buffer, as documented;
// - `unfinished_data` ending at the end of that buffer (public API, but an implementation detail).
fn read_uoffset(written: &[u8], at: usize) -> UOffsetT {
    UOffsetT::from_le_bytes([
        written[at],
        written[at + 1],
        written[at + 2],
        written[at + 3],
    ])
}

/// `offset` counts back from the end of the builder, as `WIPOffset::value` does.
fn written_string(written: &[u8], offset: UOffsetT) -> &[u8] {
    let at = written.len() - offset as usize;
    let len = read_uoffset(written, at) as usize;
    &written[at + 4..at + 4 + len]
}

/// Yields the targets of a written offset vector as `WIPOffset::value`s.
fn written_offsets(written: &[u8], offset: UOffsetT) -> impl Iterator<Item = UOffsetT> + '_ {
    let at = written.len() - offset as usize;
    (0..read_uoffset(written, at)).map(move |i| {
        let element = 4 + 4 * i;
        offset - element - read_uoffset(written, at + element as usize)
    })
}

fn write_dtype_table<'fb>(
    fbb: &mut FlatBufferBuilder<'fb>,
    key: &DTypeKey,
) -> WIPOffset<fb::DType<'fb>> {
    let (type_type, type_) = match *key {
        DTypeKey::Null => (
            fb::Type::Null,
            fb::Null::create(fbb, &fb::NullArgs {}).as_union_value(),
        ),
        DTypeKey::Bool(n) => (
            fb::Type::Bool,
            fb::Bool::create(fbb, &fb::BoolArgs { nullable: n.into() }).as_union_value(),
        ),
        DTypeKey::Primitive(ptype, n) => (
            fb::Type::Primitive,
            fb::Primitive::create(
                fbb,
                &fb::PrimitiveArgs {
                    ptype: ptype.into(),
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Decimal(dt, n) => (
            fb::Type::Decimal,
            fb::Decimal::create(
                fbb,
                &fb::DecimalArgs {
                    precision: dt.precision(),
                    scale: dt.scale(),
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Utf8(n) => (
            fb::Type::Utf8,
            fb::Utf8::create(fbb, &fb::Utf8Args { nullable: n.into() }).as_union_value(),
        ),
        DTypeKey::Binary(n) => (
            fb::Type::Binary,
            fb::Binary::create(fbb, &fb::BinaryArgs { nullable: n.into() }).as_union_value(),
        ),
        DTypeKey::FixedSizeBinary(size, n) => (
            fb::Type::FixedSizeBinary,
            fb::FixedSizeBinary::create(
                fbb,
                &fb::FixedSizeBinaryArgs {
                    size,
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Variant(n) => (
            fb::Type::Variant,
            fb::Variant::create(fbb, &fb::VariantArgs { nullable: n.into() }).as_union_value(),
        ),
        DTypeKey::List(element_type, n) => (
            fb::Type::List,
            fb::List::create(
                fbb,
                &fb::ListArgs {
                    element_type: Some(WIPOffset::new(element_type)),
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::FixedSizeList(element_type, size, n) => (
            fb::Type::FixedSizeList,
            fb::FixedSizeList::create(
                fbb,
                &fb::FixedSizeListArgs {
                    element_type: Some(WIPOffset::new(element_type)),
                    size,
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Map(key_type, value_type, keys_sorted, n) => (
            fb::Type::Map,
            fb::Map::create(
                fbb,
                &fb::MapArgs {
                    key_type: Some(WIPOffset::new(key_type)),
                    value_type: Some(WIPOffset::new(value_type)),
                    keys_sorted,
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Struct(names, dtypes, n) => (
            fb::Type::Struct_,
            fb::Struct_::create(
                fbb,
                &fb::Struct_Args {
                    names: Some(WIPOffset::new(names)),
                    dtypes: Some(WIPOffset::new(dtypes)),
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Union(names, dtypes, type_ids, n) => (
            fb::Type::Union,
            fb::Union::create(
                fbb,
                &fb::UnionArgs {
                    names: Some(WIPOffset::new(names)),
                    dtypes: Some(WIPOffset::new(dtypes)),
                    type_ids: Some(WIPOffset::new(type_ids)),
                    nullable: n.into(),
                },
            )
            .as_union_value(),
        ),
        DTypeKey::Extension(id, storage_dtype, metadata) => (
            fb::Type::Extension,
            fb::Extension::create(
                fbb,
                &fb::ExtensionArgs {
                    id: Some(WIPOffset::new(id)),
                    storage_dtype: Some(WIPOffset::new(storage_dtype)),
                    metadata: Some(WIPOffset::new(metadata)),
                },
            )
            .as_union_value(),
        ),
    };
    fb::DType::create(
        fbb,
        &fb::DTypeArgs {
            type_type,
            type_: Some(type_),
        },
    )
}

pub(super) fn write_dtype<'fb>(
    dtype: &DType,
    fbb: &mut FlatBufferBuilder<'fb>,
) -> VortexResult<Offset<'fb>> {
    let mut interner = Interner::default();
    let mut current = dtype;
    let mut parents = Vec::new();
    loop {
        let mut key = match current {
            DType::List(child, nullability) => {
                parents.push(Parent::List(*nullability));
                current = child;
                continue;
            }
            DType::FixedSizeList(child, size, nullability) => {
                parents.push(Parent::FixedSizeList(*size, *nullability));
                current = child;
                continue;
            }
            DType::Map(map, nullability) => {
                parents.push(Parent::MapKey(map, *nullability));
                current = map
                    .try_key_dtype()
                    .vortex_expect("map key dtype must be valid");
                continue;
            }
            DType::Struct(fields, _) => {
                let names = interner.write_names(fbb, fields.names());
                if let Some((first, remaining)) = fields.raw_dtypes().split_first() {
                    parents.push(Parent::Fields {
                        dtype: current,
                        names,
                        remaining,
                        offsets: Vec::with_capacity(fields.nfields()),
                    });
                    current = field(current, first);
                    continue;
                }
                interner.fields(fbb, current, names, Vec::new())
            }
            DType::Union(variants, _) => {
                let names = interner.write_names(fbb, variants.names());
                if let Some((first, remaining)) = variants.raw_dtypes().split_first() {
                    parents.push(Parent::Fields {
                        dtype: current,
                        names,
                        remaining,
                        offsets: Vec::with_capacity(variants.len()),
                    });
                    current = field(current, first);
                    continue;
                }
                interner.fields(fbb, current, names, Vec::new())
            }
            DType::Extension(extension) => {
                let id = interner.write_string(fbb, extension.id().as_ref());
                parents.push(Parent::Extension(extension, id));
                current = extension.storage_dtype();
                continue;
            }
            DType::Null => DTypeKey::Null,
            DType::Bool(n) => DTypeKey::Bool(*n),
            DType::Primitive(ptype, n) => DTypeKey::Primitive(*ptype, *n),
            DType::Decimal(dt, n) => DTypeKey::Decimal(*dt, *n),
            DType::Utf8(n) => DTypeKey::Utf8(*n),
            DType::Binary(n) => DTypeKey::Binary(*n),
            DType::FixedSizeBinary(size, n) => DTypeKey::FixedSizeBinary(*size, *n),
            DType::Variant(n) => DTypeKey::Variant(*n),
        };
        loop {
            let completed = interner.table(fbb, key);
            key = match parents.pop() {
                None => return Ok(WIPOffset::new(completed)),
                Some(Parent::List(n)) => DTypeKey::List(completed, n),
                Some(Parent::FixedSizeList(size, n)) => DTypeKey::FixedSizeList(completed, size, n),
                Some(Parent::MapKey(map, nullability)) => {
                    parents.push(Parent::MapValue(map, nullability, completed));
                    current = map
                        .try_value_dtype()
                        .vortex_expect("map value dtype must be valid");
                    break;
                }
                Some(Parent::MapValue(map, n, key_type)) => {
                    DTypeKey::Map(key_type, completed, map.keys_sorted(), n)
                }
                Some(Parent::Fields {
                    dtype,
                    names,
                    remaining,
                    mut offsets,
                }) => {
                    offsets.push(completed);
                    if let Some((first, remaining)) = remaining.split_first() {
                        parents.push(Parent::Fields {
                            dtype,
                            names,
                            remaining,
                            offsets,
                        });
                        current = field(dtype, first);
                        break;
                    }
                    interner.fields(fbb, dtype, names, offsets)
                }
                Some(Parent::Extension(extension, id)) => DTypeKey::Extension(
                    id,
                    completed,
                    interner.write_bytes(fbb, &extension.serialize_metadata()?),
                ),
            };
        }
    }
}

#[cfg(test)]
#[path = "flatbuffers_write_tests.rs"]
mod tests;

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//
// Modified by ShardLoom on 2027-01-01 for projected stripe pricing.

use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use snafu::{OptionExt, ResultExt};

use crate::{
    column::Column,
    compression::{Compression, Decompressor},
    error::{self, IoSnafu, Result},
    proto::{self, stream::Kind},
    reader::{
        memory::{DecoderMemory, DecoderMemoryReservation},
        metadata::FileMetadata,
        ChunkReader,
    },
    schema::RootDataType,
    statistics::ColumnStatistics,
};

/// Stripe metadata parsed from the file tail metadata sections.
/// Does not contain the actual stripe bytes, as those are decoded
/// when they are required.
#[derive(Debug, Clone)]
pub struct StripeMetadata {
    /// Statistics of columns across this specific stripe
    column_statistics: Vec<ColumnStatistics>,
    /// Byte offset of start of stripe from start of file
    offset: u64,
    /// Byte length of index section
    index_length: u64,
    /// Byte length of data section
    data_length: u64,
    /// Byte length of footer section
    footer_length: u64,
    /// Number of rows in the stripe
    number_of_rows: u64,
}

impl StripeMetadata {
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn index_length(&self) -> u64 {
        self.index_length
    }

    pub fn data_length(&self) -> u64 {
        self.data_length
    }

    pub fn footer_length(&self) -> u64 {
        self.footer_length
    }

    pub fn number_of_rows(&self) -> u64 {
        self.number_of_rows
    }

    pub fn column_statistics(&self) -> &[ColumnStatistics] {
        &self.column_statistics
    }

    pub fn footer_offset(&self) -> u64 {
        self.offset + self.index_length + self.data_length
    }

    /// Count all bytes this stripe would request for each physical mask.
    /// The one footer inspection uses the decoder's caller-funded workspace.
    /// Each projected read must still pay for its own footer and root streams.
    pub fn projected_read_bytes<R: ChunkReader, const N: usize>(
        &self,
        reader: &mut R,
        file: &FileMetadata,
        projections: &[crate::projection::ProjectionMask; N],
        memory: &Arc<dyn DecoderMemory>,
    ) -> Result<[u64; N]> {
        let footer = self.read_footer(reader, file, Some(memory))?;
        let mut totals = [self.footer_length(); N];
        for stream in &footer.streams {
            for (projection, total) in projections.iter().zip(&mut totals) {
                if projection.is_index_projected(stream.column() as usize) {
                    *total = total
                        .checked_add(stream.length())
                        .context(error::OutOfSpecSnafu {
                            msg: "ORC projected stream length overflow",
                        })?;
                }
            }
        }
        Ok(totals)
    }

    fn read_footer<R: ChunkReader>(
        &self,
        reader: &mut R,
        file: &FileMetadata,
        memory: Option<&Arc<dyn DecoderMemory>>,
    ) -> Result<Arc<crate::column::ColumnFooter>> {
        let footer = reader
            .get_bytes(self.footer_offset(), self.footer_length())
            .context(IoSnafu)?;
        footer::read(
            footer,
            file.compression(),
            memory,
            self,
            file.root_data_type(),
        )
    }
}

impl TryFrom<(&proto::StripeInformation, &proto::StripeStatistics)> for StripeMetadata {
    type Error = error::OrcError;

    fn try_from(value: (&proto::StripeInformation, &proto::StripeStatistics)) -> Result<Self> {
        let (info, statistics) = value;
        let column_statistics = statistics
            .col_stats
            .iter()
            .map(TryFrom::try_from)
            .collect::<Result<Vec<_>>>()?;
        let mut result = Self::try_from(info)?;
        result.column_statistics = column_statistics;
        Ok(result)
    }
}

impl TryFrom<&proto::StripeInformation> for StripeMetadata {
    type Error = error::OrcError;

    fn try_from(value: &proto::StripeInformation) -> Result<Self> {
        Ok(Self {
            column_statistics: vec![],
            offset: value.offset.context(error::OutOfSpecSnafu {
                msg: "stripe offset missing",
            })?,
            index_length: value.index_length.context(error::OutOfSpecSnafu {
                msg: "stripe index length missing",
            })?,
            data_length: value.data_length.context(error::OutOfSpecSnafu {
                msg: "stripe data length missing",
            })?,
            footer_length: value.footer_length.context(error::OutOfSpecSnafu {
                msg: "stripe footer length missing",
            })?,
            number_of_rows: value.number_of_rows.context(error::OutOfSpecSnafu {
                msg: "stripe row count missing",
            })?,
        })
    }
}

#[derive(Debug)]
pub struct Stripe {
    columns: Vec<Column>,
    stream_map: StreamMap,
    number_of_rows: usize,
    tz: Option<chrono_tz::Tz>,
    pub(crate) cpp_writer: bool,
}

impl Stripe {
    pub fn new<R: ChunkReader>(
        reader: &mut R,
        file_metadata: &FileMetadata,
        projected_data_type: &RootDataType,
        info: &StripeMetadata,
    ) -> Result<Self> {
        Self::new_with_memory(reader, file_metadata, projected_data_type, info, None)
    }

    pub(crate) fn new_with_memory<R: ChunkReader>(
        reader: &mut R,
        file_metadata: &FileMetadata,
        projected_data_type: &RootDataType,
        info: &StripeMetadata,
        memory: Option<Arc<dyn DecoderMemory>>,
    ) -> Result<Self> {
        let mut footer = info.read_footer(reader, file_metadata, memory.as_ref())?;
        let structure_credit = admit_structure(projected_data_type, &mut footer, memory.as_ref())?;

        let columns: Vec<Column> = projected_data_type
            .children()
            .iter()
            .map(|col| {
                Column::new_with_footer(
                    col.name().to_string(),
                    col.data_type().clone(),
                    footer.clone(),
                )
            })
            .collect();

        let mut stream_map = stream_map_capacity(projected_data_type, &footer)?;
        let mut stream_offset = info.offset();
        for stream in &footer.streams {
            let length = stream.length();
            let column_id = stream.column();
            if projected_data_type.contains_column_index(column_id as usize) {
                let kind = stream.kind();
                let data = reader.get_bytes(stream_offset, length).context(IoSnafu)?;
                stream_map.insert((column_id, kind), data);
            }
            stream_offset += length;
        }

        let tz = footer
            .writer_timezone
            .as_ref()
            // TODO: make this return error
            .map(|a| a.parse::<chrono_tz::Tz>().unwrap());

        Ok(Self {
            columns,
            stream_map: StreamMap {
                inner: stream_map,
                compression: file_metadata.compression(),
                memory,
                _structure_credit: structure_credit,
            },
            number_of_rows: info.number_of_rows() as usize,
            tz,
            cpp_writer: file_metadata.cpp_writer,
        })
    }

    // TODO: reduce duplication with above
    #[cfg(feature = "async")]
    pub async fn new_async<R: crate::reader::AsyncChunkReader>(
        reader: &mut R,
        file_metadata: &FileMetadata,
        projected_data_type: &RootDataType,
        info: &StripeMetadata,
    ) -> Result<Self> {
        Self::new_async_with_memory(reader, file_metadata, projected_data_type, info, None).await
    }

    #[cfg(feature = "async")]
    pub(crate) async fn new_async_with_memory<R: crate::reader::AsyncChunkReader>(
        reader: &mut R,
        file_metadata: &FileMetadata,
        projected_data_type: &RootDataType,
        info: &StripeMetadata,
        memory: Option<Arc<dyn DecoderMemory>>,
    ) -> Result<Self> {
        let footer = reader
            .get_bytes(info.footer_offset(), info.footer_length())
            .await
            .context(IoSnafu)?;
        let mut footer = footer::read(
            footer,
            file_metadata.compression(),
            memory.as_ref(),
            info,
            file_metadata.root_data_type(),
        )?;
        let structure_credit = admit_structure(projected_data_type, &mut footer, memory.as_ref())?;

        let columns: Vec<Column> = projected_data_type
            .children()
            .iter()
            .map(|col| {
                Column::new_with_footer(
                    col.name().to_string(),
                    col.data_type().clone(),
                    footer.clone(),
                )
            })
            .collect();

        let mut stream_map = stream_map_capacity(projected_data_type, &footer)?;
        let mut stream_offset = info.offset();
        for stream in &footer.streams {
            let length = stream.length();
            let column_id = stream.column();
            if projected_data_type.contains_column_index(column_id as usize) {
                let kind = stream.kind();
                let data = reader
                    .get_bytes(stream_offset, length)
                    .await
                    .context(IoSnafu)?;
                stream_map.insert((column_id, kind), data);
            }

            stream_offset += length;
        }

        let tz = footer
            .writer_timezone
            .as_ref()
            // TODO: make this return error
            .map(|a| a.parse::<chrono_tz::Tz>().unwrap());

        Ok(Self {
            columns,
            stream_map: StreamMap {
                inner: stream_map,
                compression: file_metadata.compression(),
                memory,
                _structure_credit: structure_credit,
            },
            number_of_rows: info.number_of_rows() as usize,
            tz,
            cpp_writer: file_metadata.cpp_writer,
        })
    }

    pub fn number_of_rows(&self) -> usize {
        self.number_of_rows
    }

    pub fn stream_map(&self) -> &StreamMap {
        &self.stream_map
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub fn writer_tz(&self) -> Option<chrono_tz::Tz> {
        self.tz
    }

    /// Parse row indexes from the stripe index section
    ///
    /// According to ORC spec, row indexes are only loaded when predicate pushdown
    /// is used or when seeking to a particular row. This function performs lazy
    /// parsing of ROW_INDEX streams from the stripe's index section.
    ///
    /// # Arguments
    ///
    /// * `file_metadata` - File metadata containing row_index_stride
    ///
    /// # Returns
    ///
    /// * `Ok(StripeRowIndex)` - Parsed row indexes for all primitive columns
    /// * `Err(OrcError)` - If parsing fails or row_index_stride is not available
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use orc_rust::stripe::Stripe;
    /// # use orc_rust::reader::metadata::FileMetadata;
    /// # fn example(stripe: &Stripe, file_metadata: &FileMetadata) -> Result<(), Box<dyn std::error::Error>> {
    /// let row_index = stripe.read_row_indexes(file_metadata)?;
    /// // Access statistics for each row group
    /// if let Some(col_index) = row_index.column(0) {
    ///     for row_group_idx in 0..col_index.num_row_groups() {
    ///         if let Some(stats) = col_index.row_group_stats(row_group_idx) {
    ///             println!("Row group {}: {:?}", row_group_idx, stats);
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn read_row_indexes(
        &self,
        file_metadata: &crate::reader::metadata::FileMetadata,
    ) -> Result<crate::row_index::StripeRowIndex> {
        let rows_per_group = file_metadata.row_index_stride().unwrap_or(10_000); // Default per ORC spec

        crate::row_index::parse_stripe_row_indexes(
            &self.stream_map,
            &self.columns,
            self.number_of_rows,
            rows_per_group,
        )
    }
}

#[derive(Debug)]
pub struct StreamMap {
    /// <(ColumnId, Kind), Bytes>
    inner: HashMap<(u32, Kind), Bytes>,
    compression: Option<Compression>,
    memory: Option<Arc<dyn DecoderMemory>>,
    _structure_credit: Option<Arc<dyn DecoderMemoryReservation>>,
}

fn admit_structure(
    root: &RootDataType,
    footer: &mut Arc<crate::column::ColumnFooter>,
    memory: Option<&Arc<dyn DecoderMemory>>,
) -> Result<Option<Arc<dyn DecoderMemoryReservation>>> {
    let Some(memory) = memory else {
        return Ok(None);
    };
    let credit: Arc<dyn DecoderMemoryReservation> = memory
        .reserve(crate::reader::structure_memory::stripe(root, footer)?)
        .context(IoSnafu)?
        .into();
    let held = Arc::get_mut(footer)
        .ok_or_else(|| {
            crate::reader::memory::invalid("stripe footer unexpectedly shared before admission")
        })
        .context(IoSnafu)?;
    held.structure_credit = Some(Arc::clone(&credit));
    Ok(Some(credit))
}

fn stream_map_capacity(
    root: &RootDataType,
    footer: &crate::proto::StripeFooter,
) -> Result<HashMap<(u32, Kind), Bytes>> {
    let entries = footer
        .streams
        .iter()
        .filter(|stream| root.contains_column_index(stream.column() as usize))
        .count();
    let mut map = HashMap::new();
    map.try_reserve(entries)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::Other, error))
        .context(IoSnafu)?;
    Ok(map)
}

impl StreamMap {
    pub(crate) fn memory(&self) -> Option<Arc<dyn DecoderMemory>> {
        self.memory.clone()
    }

    pub(crate) fn get_checked(&self, column: &Column, kind: Kind) -> Result<Decompressor> {
        Ok(self
            .get_opt_checked(column, kind)?
            .unwrap_or_else(Decompressor::empty))
    }

    pub(crate) fn get_opt_checked(
        &self,
        column: &Column,
        kind: Kind,
    ) -> Result<Option<Decompressor>> {
        self.get_opt(column, kind)
            .map(|mut reader| {
                reader.prepare().context(error::IoSnafu)?;
                Ok(reader)
            })
            .transpose()
    }

    pub fn get(&self, column: &Column, kind: Kind) -> Decompressor {
        // There is edge case where if column has no data then the stream might be omitted entirely
        // (e.g. if there is only 1 null element, then it'll have present stream, but no data stream)
        // See the integration::meta_data test for an example of this
        // TODO: some better way to handle this?
        self.get_opt(column, kind)
            .unwrap_or_else(Decompressor::empty)
    }

    pub fn get_opt(&self, column: &Column, kind: Kind) -> Option<Decompressor> {
        let column_id = column.column_id();

        self.inner
            .get(&(column_id, kind))
            .cloned()
            .map(|data| match &self.memory {
                Some(memory) => {
                    Decompressor::new_with_memory(data, self.compression, Arc::clone(memory))
                }
                None => Decompressor::new(data, self.compression, vec![]),
            })
    }
}

#[path = "stripe_footer.rs"]
mod footer;

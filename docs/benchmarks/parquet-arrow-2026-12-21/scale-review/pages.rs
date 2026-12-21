// SPDX-License-Identifier: Apache-2.0
//! Inspect the physical Parquet pages, without executing a query.
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::{collections::BTreeMap, env, fs::File};

fn main() {
    for path in env::args().skip(1) {
        let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        let mut shapes = BTreeMap::new();
        for group in 0..reader.num_row_groups() {
            let group_reader = reader.get_row_group(group).unwrap();
            for column in 0..group_reader.num_columns() {
                let meta = group_reader.metadata().column(column);
                let name = meta.column_path().string();
                if name != "label" {
                    continue;
                }
                let mut pages = group_reader.get_column_page_reader(column).unwrap();
                let mut profile = (0u32, 0u32, 0u32, 0u32, 0u32);
                while let Some(page) = pages.get_next_page().unwrap() {
                    if page.is_dictionary_page() {
                        profile.0 += page.num_values();
                        let mut b = page.buffer().as_ref();
                        for _ in 0..page.num_values() {
                            let len = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                            b = &b[4..];
                            let text = std::str::from_utf8(&b[..len]).unwrap();
                            profile.1 += u32::from(text.starts_with("needle"));
                            b = &b[len..];
                        }
                        assert!(b.is_empty());
                    } else {
                        profile.2 += 1;
                        if matches!(
                            page.encoding(),
                            parquet::basic::Encoding::RLE_DICTIONARY
                                | parquet::basic::Encoding::PLAIN_DICTIONARY
                        ) {
                            profile.3 += page.num_values();
                        } else {
                            profile.4 += page.num_values();
                        }
                    }
                }
                assert_eq!(i64::from(profile.3 + profile.4), meta.num_values());
                *shapes.entry((name, profile)).or_insert(0usize) += 1;
            }
        }
        println!("{path}");
        for ((name, (dict, hits, pages, coded, plain)), groups) in shapes {
            println!("{name} {groups} {dict} {hits} {pages} {coded} {plain}");
        }
    }
}

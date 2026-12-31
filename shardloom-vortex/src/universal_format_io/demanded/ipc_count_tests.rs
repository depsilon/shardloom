//! Exact IPC cardinality has the normal source-generation and credit owners.
use super::*;
use crate::{
    resident_session::ResidentVortexSession, universal_format_io::demanded::LocalColumnarSource,
};
use shardloom_plan::SourceDemand;

fn footer(bytes: &[u8]) -> (usize, arrow_ipc::Footer<'_>) {
    let end = bytes.len() - 10;
    let length = arrow_ipc::reader::read_footer_length(bytes[end..].try_into().unwrap()).unwrap();
    (
        length,
        arrow_ipc::root_as_footer(&bytes[end - length..end]).unwrap(),
    )
}

#[test]
fn native_owned_ipc_count_proves_only_headers_across_grants_and_reuse() {
    let large = RecordBatch::try_from_iter([(
        "text",
        Arc::new(StringArray::from(vec!["x".repeat(1 << 20)])) as ArrayRef,
    )])
    .unwrap();
    let bytes = encode(&[large.slice(0, 0), large], false, None, false);
    let (size, meta) = footer(&bytes);
    let headers: u64 = meta
        .recordBatches()
        .unwrap()
        .iter()
        .map(|block| u64::try_from(block.metaDataLength()).unwrap())
        .sum();
    assert!(headers > 0);
    let fixture = Fixture::new(&bytes);
    let token = CancellationToken::default();
    // The fingerprint is an explicit read of every byte, even when the grant
    // is smaller than one field. The count itself still reads only headers.
    for (grant, fingerprint) in [(512 << 10, false), (512 << 10, true), (16 << 20, true)] {
        let session = ResidentVortexSession::new(grant, 1).unwrap();
        let pool = session.shared_memory_pool();
        let source = LocalColumnarSource::admit_with_content_fingerprint(
            &fixture.0,
            "arrow-ipc",
            fingerprint,
            &pool,
            &token,
        )
        .unwrap();
        assert_eq!(
            source.regions,
            crate::universal_format_io::demanded::source::RegionAccess::Messages(2)
        );
        let adapter = &source;
        assert_eq!(adapter.row_count_hint(&token).unwrap(), None);
        let full = source
            .prepare(&SourceDemand::default(), &session, &token)
            .unwrap();
        assert!(!full.has_bound_regions());
        assert_eq!(full.bound_extent(), None);
        assert!(!full.can_stage_payload());
        assert!(full.supports_ordered_replay());
        let prefix = source
            .prepare(
                &SourceDemand {
                    max_rows: Some(1),
                    ..SourceDemand::default()
                },
                &session,
                &token,
            )
            .unwrap();
        for _ in 0..2 {
            let (rows, report) = session
                .with_native_execution_context(&token, |context| {
                    assert!(prefix.exact_metadata(&mut [], context)?.is_none());
                    full.exact_metadata(&mut [], context)
                })
                .unwrap()
                .unwrap();
            assert_eq!(rows, 1);
            assert_eq!(report.metadata_read_bytes, size as u64 + 16 + headers);
            assert_eq!(
                report.fingerprint_read_bytes,
                if fingerprint { bytes.len() as u64 } else { 0 }
            );
            assert_eq!(report.content_fingerprints.len(), usize::from(fingerprint));
            if fingerprint {
                let expected = bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |v, &b| {
                    (v ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
                });
                assert_eq!(
                    report.content_fingerprints,
                    [format!("fnv64:{expected:016x}")]
                );
            }
            assert_eq!((report.data_read_bytes, report.data_read_requests), (0, 0));
            assert_eq!((report.rows_decoded, report.projected_columns), (0, 0));
        }
        assert_eq!(adapter.row_count_hint(&token).unwrap(), None);
        drop((prefix, full, source, session));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
        assert!(pool.snapshot().peak_reserved_bytes <= grant);
    }
}

#[test]
fn native_owned_ipc_count_rejects_malformed_later_headers_and_rechecks_generation() {
    let mut bytes = encode(&native_batches(), false, Some(CompressionType::ZSTD), false);
    let (_, meta) = footer(&bytes);
    let last = meta.recordBatches().unwrap().get(2);
    let start = usize::try_from(last.offset()).unwrap();
    let end = start + usize::try_from(last.metaDataLength()).unwrap();
    let message = arrow_ipc::root_as_message(&bytes[start + 8..end]).unwrap();
    let batch = message.header_as_record_batch().unwrap();
    let field = batch.nodes().unwrap().get(0);
    let offset = field.0.as_ptr().addr() - bytes.as_ptr().addr();
    bytes[offset..offset + 8].copy_from_slice(&31_i64.to_le_bytes());
    let fixture = Fixture::new(&bytes);
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let source = LocalColumnarSource::admit(&fixture.0, "arrow-ipc", &pool, &token).unwrap();
    let prepared = source
        .prepare(&SourceDemand::default(), &session, &token)
        .unwrap();
    let result = session
        .with_native_execution_context(&token, |context| prepared.exact_metadata(&mut [], context));
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("IPC top-level field length")
    );
    drop((prepared, source));
    let valid = Fixture::new(&encode(&native_batches(), false, None, false));
    let source = LocalColumnarSource::admit(&valid.0, "arrow-ipc", &pool, &token).unwrap();
    let prepared = source
        .prepare(&SourceDemand::default(), &session, &token)
        .unwrap();
    let result = session.with_native_execution_context(&token, |context| {
        assert_eq!(prepared.exact_metadata(&mut [], context)?.unwrap().0, 96);
        fs::write(&valid.0, b"replaced after counting").unwrap();
        Ok(())
    });
    assert!(result.is_err());
    assert!(
        session
            .with_native_execution_context(&token, |context| {
                prepared.exact_metadata(&mut [], context)
            })
            .is_err()
    );
    drop((prepared, source, session));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn native_owned_ipc_count_declines_dictionary_and_stream_before_reader_admission() {
    let labels = [dictionary(&["east", "west"], vec![None, Some(1)])];
    for bytes in [
        encode(&labels, false, None, false),
        encode(&native_batches(), true, None, false),
    ] {
        let fixture = Fixture::new(&bytes);
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let pool = session.shared_memory_pool();
        let token = CancellationToken::default();
        let source = LocalColumnarSource::admit(&fixture.0, "arrow-ipc", &pool, &token).unwrap();
        assert_eq!(
            source.regions,
            crate::universal_format_io::demanded::source::RegionAccess::Sequential
        );
        let prepared = source
            .prepare(&SourceDemand::default(), &session, &token)
            .unwrap();
        session
            .with_native_execution_context(&token, |context| {
                let _pressure =
                    pool.reserve(pool.snapshot().limit_bytes - pool.snapshot().reserved_bytes)?;
                assert!(prepared.exact_metadata(&mut [], context)?.is_none());
                Ok(())
            })
            .unwrap();
        drop((prepared, source, session));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

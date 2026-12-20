//! The same observer checks full declarations on the caller and on the
//! resident worker. Validate the work split without clocks or sleeps.
use super::*;
use crate::resident_session::ResidentVortexSession;
use std::{
    fmt::Write as _,
    sync::atomic::{AtomicBool, AtomicUsize},
};

const PAGE: usize = positions::INITIAL_ROWS;
const ROWS: usize = 5 * PAGE + 37;

fn records(count: usize) -> String {
    let mut text = "id,tag\r\n".to_string();
    for i in 0..count {
        if i.is_multiple_of(PAGE) {
            text.push_str("\n\r\n");
        }
        let tag = match i {
            16_391 => "",
            24_575 => "\"two\r\nlines\"",
            _ => "x0123456789012345678901234567890123456789012345678901234567890123456789",
        };
        writeln!(text, "{i},{tag}").unwrap();
    }
    text
}

fn admit(
    root: &Fixture,
    session: &ResidentVortexSession,
    token: &CancellationToken,
    observer: TextPositionalObserver,
    partial: bool,
    limit: Option<usize>,
) -> Result<Arc<TextSource>> {
    let mut input = TextDiscovery::open(&root.0, TextFraming::Csv, session.memory(), token)?
        .with_declared_workers(session)
        .with_projection_hint(session, &["id".to_string()].into())
        .with_positional_observer(observer);
    assert_eq!(input.header()?.value(), b"id,tag\r");
    let mut fields = vec![Field::new("id", DataType::Int64, true)];
    if !partial {
        fields.push(Field::new("tag", DataType::Utf8, true));
    }
    let decode = TextRecords::Positional(Arc::new(|raw, _, _| {
        let (id, tag) = raw.split_once(',').unwrap();
        Ok(vec![
            ScalarValue::Int64(id.parse().unwrap()),
            ScalarValue::Utf8(tag.to_owned()),
        ])
    }));
    input.admit(
        decode,
        Some(&Schema::new(fields)),
        limit,
        &["id".into(), "tag".into()],
        None,
    )
}

fn observe(raw: &str, row: &mut TextObservation<'_>) -> Result<()> {
    let (id, tag) = raw.split_once(',').unwrap();
    if row.requests_value() {
        row.inferred(&ScalarValue::Int64(id.parse().unwrap()))?;
    } else {
        row.declared(false)?;
    }
    if tag.is_empty() {
        row.inferred(&ScalarValue::Null)
    } else {
        row.text()
    }
}

#[derive(Default)]
struct Counts {
    worker: AtomicUsize,
    caller: AtomicUsize,
}

impl Counts {
    fn track(self: &Arc<Self>) -> TextPositionalObserver {
        let ids = Arc::clone(self);
        let caller = std::thread::current().id();
        Arc::new(move |raw, row, _| {
            let count = if caller == std::thread::current().id() {
                &ids.caller
            } else {
                &ids.worker
            };
            count.fetch_add(1, Ordering::Relaxed);
            observe(raw, row)
        })
    }

    fn assert_split(&self, rows: usize, worker: usize) {
        assert_eq!(self.worker.load(Ordering::Relaxed), worker);
        assert_eq!(
            self.caller.load(Ordering::Relaxed),
            rows - super::super::super::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS - worker
        );
    }
}

fn check_id_pages(source: &TextSource, rows: usize) {
    let coverage = source.coverage.as_ref().expect("retained declared ids");
    let schema = Arc::new(source.schema().project(&[0]).unwrap());
    let mut reader = coverage.bind(&[0], 0).unwrap();
    let mut start = 0;
    while start < rows {
        let batch = reader
            .read(coverage, &schema, start, 3811)
            .unwrap()
            .unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(!ids.is_empty());
        assert_eq!(ids.null_count(), 0);
        for id in ids.values() {
            assert_eq!(usize::try_from(*id).unwrap(), start);
            start += 1;
        }
    }
    assert_eq!(start, rows);
    assert!(coverage.bind(&[0], 0).is_none());
}

#[test]
fn declared_pages_move_split_utf8_and_quotes_back_to_the_same_cursor() {
    // Make the real refill split a multi-byte value, the first quote
    // of an escaped pair, and a CRLF inside a quoted field in turn.
    let token = CancellationToken::default();
    let pool = LiveMemoryPool::new(2 << 20).unwrap();
    for (before, after) in [
        (&"雪".as_bytes()[..1], &"雪".as_bytes()[1..]),
        (&b"\""[..], &b"\""[..]),
        (&b"\r"[..], &b"\n"[..]),
    ] {
        let mut input = vec![b'\n'; 65_536 - 32];
        let start = input.len();
        input.extend_from_slice(b"7,\"");
        input.resize(65_536 - before.len(), b'a');
        input.extend_from_slice(before);
        input.extend_from_slice(after);
        input.extend_from_slice(b"first\n");
        input.resize(65_536 + 17_000, b'b');
        input.extend_from_slice(b"last\"\r");
        let end = input.len();
        input.extend_from_slice(b"\n8,next\n");
        let expected = input[start..end].to_vec();
        let mut reader = Frames::from_reader(
            Path::new("split.csv"),
            Box::new(std::io::Cursor::new(input)),
            TextFraming::Csv,
            false,
            &pool,
            &token,
        )
        .unwrap();
        let mut record = reader.new_record().unwrap();
        assert!(!reader.line_record(&mut record, 16 << 10).unwrap());
        assert_eq!(record.value(), &expected[..32]);
        assert_eq!(reader.resume_quote, Some(before != b"\""));
        assert!(reader.next_into(&mut record).unwrap());
        assert_eq!(reader.bytes(&record), expected);
        assert_eq!(reader.resume_quote, None);
        assert!(reader.next_into(&mut record).unwrap());
        assert_eq!(reader.bytes(&record), b"8,next");
        assert!(!reader.next_into(&mut record).unwrap());
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn declared_pages_check_free_credit_before_a_large_record() {
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(256 << 20, 4).unwrap();
    let before = session.snapshot().memory;
    let pressure = session.memory().reserve(240 << 20).unwrap();
    let mut input = records(2 * PAGE + 1);
    writeln!(input, "{},{}", 2 * PAGE + 1, "x".repeat(262_144)).unwrap();
    let root = Fixture::bytes("csv", input.as_bytes());
    let counts = Arc::new(Counts::default());
    let actual = admit(&root, &session, &token, counts.track(), false, None).unwrap();
    counts.assert_split(2 * PAGE + 2, 0);
    assert_eq!(actual.discovery_bytes(), input.len() as u64);
    assert_eq!(actual.rows(), 2 * PAGE + 2);
    check_id_pages(&actual, actual.rows());
    drop((actual, pressure));
    let after = session.snapshot().memory;
    assert_eq!(after.reserved_bytes, before.reserved_bytes);
    assert_eq!(after.denied_reservations, before.denied_reservations);
}

#[test]
fn declared_pages_continue_a_split_quote_and_keep_the_partial_builder() {
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(256 << 20, 2).unwrap();
    let before = session.snapshot().memory.reserved_bytes;
    let mut input = records(3 * PAGE + 17);
    // The first fragment ends in the middle of a quoted field. The next
    // buffer exceeds the window's row limit, and includes a quoted LF.
    let offset = (input.len() + 128).next_multiple_of(65_536) - 48;
    input.push_str(&"\n".repeat(offset - input.len()));
    assert_eq!(input.len() % 65_536, 65_536 - 48);
    write!(
        input,
        "{},\"a\n{}\ntrailing\"\r\n{},",
        3 * PAGE + 17,
        "b".repeat(70_000),
        3 * PAGE + 18
    )
    .unwrap();
    let root = Fixture::bytes("csv", input.as_bytes());
    let counts = Arc::new(Counts::default());
    let actual = admit(&root, &session, &token, counts.track(), false, None).unwrap();
    let total = 3 * PAGE + 19;
    counts.assert_split(total, if session.parallelism() > 1 { PAGE } else { 0 });
    assert_eq!(actual.discovery_bytes(), input.len() as u64);
    assert_eq!(actual.rows(), total);
    assert!(actual.largest_record_bytes >= 70_000);
    check_id_pages(&actual, total);
    drop(actual);
    assert_eq!(session.snapshot().memory.reserved_bytes, before);
}

#[test]
fn declared_pages_share_work_preserve_nulls_offsets_and_profile_and_release_credit() {
    let input = records(ROWS);
    let root = Fixture::bytes("csv", input.as_bytes());
    let token = CancellationToken::default();
    let reference = ResidentVortexSession::new(256 << 20, 1).unwrap();
    let serial = Arc::new(Counts::default());
    let expected = admit(&root, &reference, &token, serial.track(), false, None).unwrap();
    serial.assert_split(ROWS, 0);
    for (limit, lanes) in [(256, 2), (256, 3), (256, 6), (32, 2)] {
        let session = ResidentVortexSession::new(limit << 20, lanes).unwrap();
        let before = session.snapshot();
        let split = Arc::new(Counts::default());
        let actual = admit(&root, &session, &token, split.track(), false, None).unwrap();
        let worker = match (limit, session.parallelism()) {
            (256, 2) => 2 * PAGE,
            (256, 3 | 4) => 3 * PAGE,
            (256, 5..) => 4 * PAGE,
            _ => 0,
        };
        split.assert_split(ROWS, worker);
        assert_eq!(actual.rows(), ROWS);
        assert_eq!(actual.discovery_bytes(), input.len() as u64);
        assert_eq!(actual.schema(), expected.schema());
        assert!(!actual.schema().field(0).is_nullable());
        assert!(actual.schema().field(1).is_nullable());
        assert_eq!(actual.first_batch_profile(), expected.first_batch_profile());
        assert_eq!(actual.record_offsets(), expected.record_offsets());
        assert_eq!(actual.largest_record_bytes, expected.largest_record_bytes);
        check_id_pages(&actual, ROWS);
        drop(actual);
        let after = session.snapshot();
        assert_eq!(after.completed_executions, before.completed_executions);
        assert_eq!(after.memory.reserved_bytes, before.memory.reserved_bytes);
        assert_eq!(
            after.memory.denied_reservations,
            before.memory.denied_reservations
        );
    }
}

#[test]
fn declared_pages_decline_busy_grants_partial_hints_row_caps_and_compression() {
    let input = records(ROWS);
    let root = Fixture::bytes("csv", input.as_bytes());
    let zipped = Fixture::bytes("csv.gz", &compressed("gz", input.as_bytes()));
    let session = ResidentVortexSession::new(256 << 20, 2).unwrap();
    let before = session.snapshot().memory.reserved_bytes;
    let token = CancellationToken::default();
    let check = |file, partial, limit| {
        let counts = Arc::new(Counts::default());
        let source = admit(file, &session, &token, counts.track(), partial, limit)?;
        counts.assert_split(ROWS, 0);
        assert_eq!(source.rows(), ROWS);
        Ok(())
    };
    session
        .with_native_execution_context(&token, |_| check(&root, false, None))
        .unwrap();
    check(&root, true, None).unwrap();
    check(&root, false, Some(ROWS)).unwrap();
    check(&zipped, false, None).unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, before);
}

#[test]
fn declared_pages_join_earlier_errors_before_later_codecs_or_framing() {
    let prefix = records(2 * PAGE + 8);
    assert!(prefix.len() > 1 << 20);
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(256 << 20, 2).unwrap();
    let before = session.snapshot().memory.reserved_bytes;
    for suffix in ["", "9,\"truncated", "a,b\n"] {
        let root = Fixture::bytes("csv", format!("{prefix}{suffix}").as_bytes());
        let seen = Arc::new(AtomicBool::new(false));
        let later = Arc::clone(&seen);
        let observer: TextPositionalObserver = Arc::new(move |raw, row, _| {
            if raw.starts_with("16383,") {
                return Err(failed("first observed field"));
            }
            if raw.starts_with("16384,") {
                later.store(true, Ordering::Relaxed);
                return Err(failed("later observed field"));
            }
            observe(raw, row)
        });
        let error = admit(&root, &session, &token, observer, false, None)
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("first observed field"),
            "{error}"
        );
        assert_eq!(seen.load(Ordering::Relaxed), session.parallelism() > 1);
        assert!(!token.is_cancelled());
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
    }
}

#[test]
fn declared_pages_cancel_drain_and_check_final_identity() {
    let session = ResidentVortexSession::new(256 << 20, 2).unwrap();
    let before = session.snapshot().memory.reserved_bytes;
    for cancel in [true, false] {
        let root = Fixture::bytes("csv", records(ROWS).as_bytes());
        let token = CancellationToken::default();
        let control = token.clone();
        let file = root.0.clone();
        let observer: TextPositionalObserver = Arc::new(move |raw, row, _| {
            if raw.starts_with("8197,") {
                if cancel {
                    control.cancel();
                } else {
                    fs::write(&file, b"id,tag\n0,replaced\n").unwrap();
                }
            }
            observe(raw, row)
        });
        let error = admit(&root, &session, &token, observer, false, None)
            .err()
            .unwrap();
        let message = error.to_string().to_lowercase();
        assert!(
            message.contains(if cancel { "cancel" } else { "changed" }),
            "{error}"
        );
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
        assert_eq!(session.snapshot().completed_executions, 0);
    }
}

//! Spool behaviour tests: durability, recovery, capacity and ordering.
//!
//! These are the tests that justify the Phase 2 claim "kill -9 mid-batch loses
//! nothing already spooled". They exercise the real filesystem in a tempdir, not
//! mocks, because the failures being defended against are filesystem failures.

use std::io::Write;

use fwd_core::{decode_events, encode_events, Event};

use crate::checkpoint::Checkpoint;
use crate::Spool;

fn ev(i: usize) -> Event {
    Event::new(
        1_700_000_000_000 + i as i64,
        "web-01",
        "/var/log/app.log",
        "app_json",
        format!("event number {i}").into_bytes(),
    )
}

fn frame(range: std::ops::Range<usize>) -> Vec<u8> {
    let events: Vec<Event> = range.map(ev).collect();
    encode_events(&events).expect("encode")
}

fn open(dir: &std::path::Path, max: u64, seg: u64) -> Spool {
    Spool::open(dir, max, seg, 0).expect("open spool")
}

#[test]
fn append_then_read_back_in_order() {
    let d = tempfile::tempdir().unwrap();
    let spool = open(d.path(), 1 << 20, 1 << 16);
    for i in 0..10 {
        spool.append(&frame(i * 10..(i + 1) * 10)).unwrap();
    }
    spool.sync().unwrap();

    let mut r = spool.reader_from_checkpoint().unwrap();
    let mut seen = Vec::new();
    while let Some(rec) = r.next_record().unwrap() {
        let events = decode_events(&rec.frame).unwrap();
        seen.extend(events.into_iter().map(|e| e.time_ms));
    }
    let want: Vec<i64> = (0..100).map(|i| 1_700_000_000_000 + i as i64).collect();
    assert_eq!(seen, want);
}

#[test]
fn capacity_is_enforced_not_exceeded() {
    let d = tempfile::tempdir().unwrap();
    // Room for roughly two frames.
    let big = frame(0..200);
    let max = (big.len() as u64 + 8) * 2;
    let spool = open(d.path(), max, 1 << 20);
    spool.append(&big).unwrap();
    spool.append(&big).unwrap();
    let err = spool.append(&big).unwrap_err();
    assert!(matches!(err, crate::SpoolError::Full { .. }), "{err}");
    assert!(spool.stats().bytes_on_disk <= max);
}

#[test]
fn oversized_frame_rejected() {
    let d = tempfile::tempdir().unwrap();
    let spool = open(d.path(), 1 << 20, 4096);
    let big = frame(0..5000);
    assert!(spool.append(&big).is_err());
}

#[test]
fn segment_rolls_and_reader_crosses_boundary() {
    let d = tempfile::tempdir().unwrap();
    // Small segments force many rolls.
    let spool = Spool::open(d.path(), 8 << 20, 2048, 0).unwrap();
    for i in 0..50 {
        spool.append(&frame(i * 5..(i + 1) * 5)).unwrap();
    }
    spool.sync().unwrap();
    assert!(
        spool.stats().segments > 1,
        "expected rolling, got {:?}",
        spool.stats()
    );

    let mut r = spool.reader_from_checkpoint().unwrap();
    let mut count = 0;
    while let Some(rec) = r.next_record().unwrap() {
        count += decode_events(&rec.frame).unwrap().len();
    }
    assert_eq!(count, 250);
}

#[test]
fn ack_advances_watermark_and_deletes_segments() {
    let d = tempfile::tempdir().unwrap();
    let spool = Spool::open(d.path(), 8 << 20, 2048, 0).unwrap();
    for i in 0..20 {
        spool.append(&frame(i * 5..(i + 1) * 5)).unwrap();
    }
    spool.sync().unwrap();
    let before = spool.stats();
    assert!(before.segments >= 2);

    // Ack everything read so far.
    let mut last = Checkpoint::default();
    let mut r = spool.reader_from_checkpoint().unwrap();
    while let Some(rec) = r.next_record().unwrap() {
        last = Checkpoint::new(rec.segment_seq, rec.next_offset);
    }
    drop(r);
    spool.ack(last.segment_seq, last.offset).unwrap();
    assert_eq!(spool.checkpoint(), last);

    // Re-reading after an ack yields nothing new until more is appended.
    let mut r2 = spool.reader_from_checkpoint().unwrap();
    assert!(r2.next_record().unwrap().is_none());

    // And appending resumes correctly after the watermark.
    spool.append(&frame(500..505)).unwrap();
    spool.sync().unwrap();
    let mut r3 = spool.reader_from_checkpoint().unwrap();
    let rec = r3.next_record().unwrap().expect("newly appended record");
    assert_eq!(decode_events(&rec.frame).unwrap().len(), 5);
}

#[test]
fn ack_never_moves_backwards() {
    let d = tempfile::tempdir().unwrap();
    let spool = open(d.path(), 1 << 20, 1 << 16);
    spool.append(&frame(0..5)).unwrap();
    spool.ack(1, 100).unwrap();
    spool.ack(1, 50).unwrap();
    assert_eq!(spool.checkpoint(), Checkpoint::new(1, 100));
    spool.ack(0, 999).unwrap();
    assert_eq!(spool.checkpoint(), Checkpoint::new(1, 100));
}

#[test]
fn torn_tail_is_truncated_on_recovery() {
    let d = tempfile::tempdir().unwrap();
    {
        let spool = open(d.path(), 1 << 20, 1 << 16);
        spool.append(&frame(0..10)).unwrap();
        spool.append(&frame(10..20)).unwrap();
        spool.sync().unwrap();
    }

    // Simulate a crash mid-append: append a partial record header + body.
    let seg = d.path().join("seg-000000000000001.spool");
    let before = std::fs::metadata(&seg).unwrap().len();
    {
        let mut f = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
        f.write_all(&[0x40, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF])
            .unwrap();
        f.write_all(b"only half of a frame").unwrap();
        f.sync_all().unwrap();
    }
    assert!(std::fs::metadata(&seg).unwrap().len() > before);

    // Reopen: recovery must truncate the torn record and keep both good ones.
    let spool = open(d.path(), 1 << 20, 1 << 16);
    assert_eq!(std::fs::metadata(&seg).unwrap().len(), before);

    let mut r = spool.reader_from_checkpoint().unwrap();
    let mut n = 0;
    while let Some(rec) = r.next_record().unwrap() {
        n += decode_events(&rec.frame).unwrap().len();
    }
    assert_eq!(n, 20, "the two complete records must survive");
}

#[test]
fn corrupt_record_stops_the_reader_without_lying() {
    let d = tempfile::tempdir().unwrap();
    {
        let spool = open(d.path(), 1 << 20, 1 << 16);
        spool.append(&frame(0..10)).unwrap();
        spool.append(&frame(10..20)).unwrap();
        spool.sync().unwrap();
    }
    let seg = d.path().join("seg-000000000000001.spool");

    // Open first (recovery may truncate), then read offsets and corrupt the
    // second record's body past the first record's boundary.
    let spool = open(d.path(), 1 << 20, 1 << 16);
    let first_len = {
        let mut r = spool.reader_from_checkpoint().unwrap();
        r.next_record().unwrap().unwrap().next_offset
    };
    let mut bytes = std::fs::read(&seg).unwrap();
    let idx = (first_len as usize) + 20;
    bytes[idx] ^= 0xFF;
    std::fs::write(&seg, &bytes).unwrap();

    let mut r = spool.reader_from_checkpoint().unwrap();
    // First record is intact.
    assert!(r.next_record().unwrap().is_some());
    // Second is reported as a checksum failure, never as silent garbage.
    match r.next_record() {
        Err(segment::ReadError::Checksum { .. }) => {}
        other => panic!("expected checksum error, got {other:?}"),
    }
}

#[test]
fn drop_oldest_frees_space_but_keeps_active_segment() {
    let d = tempfile::tempdir().unwrap();
    let spool = Spool::open(d.path(), 64 << 10, 2048, 0).unwrap();
    let mut appended = 0;
    while appended < 40 {
        if spool
            .append(&frame(appended * 5..(appended + 1) * 5))
            .is_err()
        {
            break;
        }
        appended += 1;
    }
    assert!(spool.stats().segments > 1);
    assert!(spool.drop_oldest().unwrap());
    // Dropping advanced the watermark.
    assert!(spool.checkpoint().segment_seq > 1);
}

#[test]
fn reopen_preserves_pending_records_and_watermark() {
    let d = tempfile::tempdir().unwrap();
    {
        let spool = open(d.path(), 1 << 20, 1 << 16);
        spool.append(&frame(0..10)).unwrap();
        spool.append(&frame(10..20)).unwrap();
        spool.sync().unwrap();
        let mut r = spool.reader_from_checkpoint().unwrap();
        let rec = r.next_record().unwrap().unwrap();
        spool.ack(rec.segment_seq, rec.next_offset).unwrap();
    }
    let spool = open(d.path(), 1 << 20, 1 << 16);
    let mut r = spool.reader_from_checkpoint().unwrap();
    let rec = r
        .next_record()
        .unwrap()
        .expect("second record still pending after restart");
    let events = decode_events(&rec.frame).unwrap();
    assert_eq!(events[0].time_ms, ev(10).time_ms);
}

#[test]
fn empty_frame_is_rejected() {
    let d = tempfile::tempdir().unwrap();
    let spool = open(d.path(), 1 << 20, 1 << 16);
    assert!(spool.append(&[]).is_err());
}

#[test]
fn concurrent_appends_are_serialized_and_lossless() {
    use std::sync::Arc;
    let d = tempfile::tempdir().unwrap();
    let spool = Arc::new(open(d.path(), 64 << 20, 1 << 16));

    let mut handles = Vec::new();
    for t in 0..8usize {
        let s = Arc::clone(&spool);
        handles.push(std::thread::spawn(move || {
            for i in 0..25 {
                let base = t * 1000 + i * 5;
                s.append(&frame(base..base + 5)).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    spool.sync().unwrap();

    let mut r = spool.reader_from_checkpoint().unwrap();
    let mut n = 0;
    while let Some(rec) = r.next_record().unwrap() {
        n += decode_events(&rec.frame).unwrap().len();
    }
    assert_eq!(n, 8 * 25 * 5, "no frame may be lost or interleaved");
}

use crate::segment;

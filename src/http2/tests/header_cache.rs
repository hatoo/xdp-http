use super::*;

const ORDINARY: &[u8] = b"\x88\x0f\x10\x0atext/plain\x0f\x0d\x0213";

#[test]
fn repeated_metadata_keeps_bodies_and_every_latency_sample() {
    let mut t = Test::new(96);
    for id in (1..192).step_by(2) {
        t.now += Duration::from_micros(7);
        t.feed(&frame(1, 4, id, ORDINARY)).unwrap();
        t.feed(&frame(0, 0, id, b"hello ")).unwrap();
        assert_eq!(t.stats.completed, (id / 2) as u64);
        t.feed(&frame(0, 1, id, b"world!!")).unwrap();
        assert_eq!(t.hist.len(), (id / 2 + 1) as u64);
    }
    assert_eq!(
        (t.stats.completed, t.stats.errors, t.c.active()),
        (96, 0, 0)
    );
    assert_eq!((t.hist.min(), t.hist.max()), (7, 672));
    assert_eq!(t.stats.statuses[2], 96);
}

#[test]
fn primed_cache_keeps_continuation_and_transport_boundaries() {
    for header_split in 0..=ORDINARY.len() {
        let mut bytes = frame(1, 0, 3, &ORDINARY[..header_split]);
        bytes.extend(frame(9, 4, 3, &ORDINARY[header_split..]));
        bytes.extend(frame(0, 1, 3, b"hello world!!"));
        for split in 0..=bytes.len() {
            let mut t = Test::new(2);
            t.feed(&frame(1, 4, 1, ORDINARY)).unwrap();
            t.feed(&frame(0, 1, 1, b"hello world!!")).unwrap();
            t.now += Duration::from_micros(123);
            t.feed(&bytes[..split]).unwrap();
            t.feed(&bytes[split..]).unwrap();
            assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (2, 0, 2));
            assert_eq!((t.c.active(), t.hist.max()), (0, 123));
        }
    }
}

#[test]
fn cached_metadata_still_checks_status_and_trailer_semantics() {
    for block in [b"\x89\x0f\x0d\x010".as_slice(), b"\x08\x03103\x0f\x0d\x010"] {
        let mut t = Test::new(96);
        for id in (1..192).step_by(2) {
            t.feed(&frame(1, 4, id, block)).unwrap();
        }
        assert_eq!(
            (t.stats.completed, t.stats.errors, t.hist.len()),
            (0, 96, 0)
        );
        assert_eq!(t.c.active(), 0);
    }
    let mut t = Test::new(2);
    // A block valid as initial metadata becomes invalid when repeated as trailers.
    t.feed(&frame(1, 4, 1, ORDINARY)).unwrap();
    t.feed(&frame(0, 0, 1, b"hello world!!")).unwrap();
    assert!(t.feed(&frame(1, 5, 1, ORDINARY)).is_ok());
    assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (0, 1, 0));
    t.feed(&frame(1, 4, 3, ORDINARY)).unwrap();
    t.feed(&frame(0, 1, 3, b"hello world!!")).unwrap();
    assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 1, 1));
}

#[test]
fn cached_metadata_preserves_reset_timeout_late_response_and_short_body() {
    let mut t = Test::new(5);
    for id in [1, 3, 5, 7, 9] {
        t.feed(&frame(1, 4, id, ORDINARY)).unwrap();
    }
    t.feed(&frame(0, 1, 9, b"hello world!!")).unwrap();
    t.feed(&frame(3, 0, 3, &8u32.to_be_bytes())).unwrap();
    t.feed(&frame(0, 1, 5, b"short")).unwrap();
    t.feed(&frame(0, 1, 7, b"hello world!!")).unwrap();
    t.now += Duration::from_secs(2);
    t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
    t.feed(&frame(1, 4, 1, ORDINARY)).unwrap();
    t.feed(&frame(0, 1, 1, b"hello world!!")).unwrap();
    t.c.fail(&mut t.stats);
    assert_eq!(
        (t.stats.started, t.stats.completed, t.stats.errors),
        (5, 2, 3)
    );
    assert_eq!((t.stats.timeouts, t.hist.len(), t.c.active()), (1, 2, 0));
}

#[test]
fn primed_cache_does_not_hide_changed_tail_or_malformed_closed_stream() {
    for tail in [b"\xbe".as_slice(), b"\x0f", b"\x20", b"\x88"] {
        for closed in [false, true] {
            let mut t = Test::new(2);
            t.feed(&frame(1, 4, 1, ORDINARY)).unwrap();
            t.feed(&frame(0, 1, 1, b"hello world!!")).unwrap();
            if closed {
                t.feed(&frame(3, 0, 3, &8u32.to_be_bytes())).unwrap();
            }
            let mut block = ORDINARY.to_vec();
            block.extend_from_slice(tail);
            assert!(t.feed(&frame(1, 5, 3, &block)).is_err());
            t.c.fail(&mut t.stats);
            assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 1, 1));
        }
    }
}

#[test]
fn repeated_bodyless_and_empty_trailer_blocks_keep_semantics() {
    for block in [b"\x89".as_slice(), b"\x8b\x0f\x0d\x0213"] {
        let mut t = Test::new(96);
        for id in (1..192).step_by(2) {
            t.feed(&frame(1, 5, id, block)).unwrap();
        }
        assert_eq!(
            (t.stats.completed, t.stats.errors, t.hist.len()),
            (96, 0, 96)
        );
    }
    let mut t = Test::new(96);
    for id in (1..192).step_by(2) {
        t.feed(&frame(1, 4, id, ORDINARY)).unwrap();
        t.feed(&frame(0, 0, id, b"hello world!!")).unwrap();
    }
    for id in (1..192).step_by(2) {
        t.feed(&frame(1, 5, id, &[])).unwrap();
    }
    assert_eq!(
        (t.stats.completed, t.stats.errors, t.hist.len()),
        (96, 0, 96)
    );
}

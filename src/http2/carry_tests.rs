use super::*;

// The original receive assembler is an independent oracle for consumption,
// error ordering and all protocol/accounting effects at each transport cut.
fn reference_feed(t: &mut Test, data: &[u8]) -> Result<()> {
    if t.c.input.is_empty() {
        let used = t.c.parse_frames(data, t.now, &mut t.stats, &mut t.hist)?;
        t.c.input.extend_from_slice(&data[used..]);
        return Ok(());
    }
    t.c.input.extend_from_slice(data);
    let mut input = std::mem::take(&mut t.c.input);
    let used = t.c.parse_frames(&input, t.now, &mut t.stats, &mut t.hist)?;
    input.drain(..used);
    t.c.input = input;
    Ok(())
}

fn pair(streams: usize) -> (Test, Test) {
    let mut actual = Test::new(streams);
    let mut reference = Test::new(streams);
    reference.now = actual.now;
    for id in (1..actual.c.next).step_by(2) {
        actual.c.streams.get_mut(id).unwrap().started = actual.now;
        reference.c.streams.get_mut(id).unwrap().started = actual.now;
    }
    (actual, reference)
}

fn compare_step(actual: &mut Test, reference: &mut Test, data: &[u8]) -> bool {
    actual.now += Duration::from_micros(17);
    reference.now = actual.now;
    let got = actual.feed(data).map_err(|e| e.to_string());
    let want = reference_feed(reference, data).map_err(|e| e.to_string());
    assert_eq!(got, want);
    let ledger = |t: &Test| {
        (
            t.stats.started,
            t.stats.completed,
            t.stats.errors,
            t.stats.connect_errors,
            t.stats.timeouts,
            t.stats.bytes,
            t.stats.statuses,
            t.hist.len(),
        )
    };
    assert_eq!(ledger(actual), ledger(reference));
    let samples = |t: &Test| {
        if t.hist.is_empty() {
            return Vec::new();
        }
        t.hist
            .iter_recorded()
            .map(|v| (v.value_iterated_to(), v.count_at_value()))
            .collect::<Vec<_>>()
    };
    assert_eq!(samples(actual), samples(reference));
    assert_eq!(actual.c.output(), reference.c.output());
    assert_eq!(actual.c.active(), reference.c.active());
    assert_eq!(actual.c.ready(), reference.c.ready());
    assert_eq!(actual.c.retired(), reference.c.retired());
    assert_eq!(actual.c.received, reference.c.received);
    assert_eq!(actual.c.table_update, reference.c.table_update);
    assert_eq!(actual.c.next, reference.c.next);
    for id in (1..actual.c.next).step_by(2) {
        let state = |s: &mut Stream| (s.started, s.status, s.received, s.body, s.length);
        assert_eq!(
            actual.c.streams.get_mut(id).map(state),
            reference.c.streams.get_mut(id).map(state),
            "stream {id}"
        );
    }
    let headers = |c: &Client| {
        c.headers
            .as_ref()
            .map(|h| (h.stream, h.end, h.block.clone()))
    };
    assert_eq!(headers(&actual.c), headers(&reference.c));
    if got.is_ok() {
        assert_eq!(actual.c.input, reference.c.input);
        assert!(actual.c.input.len() < MAX_FRAME + 9);
    }
    got.is_ok()
}

fn response_mix() -> Vec<u8> {
    let mut wire = frame(6, 0, 0, b"12345678");
    wire.extend(frame(1, 0, 1, b"\x88\x0f"));
    wire.extend(frame(9, 4, 1, b"\x0d\x015"));
    wire.extend(frame(1, 4, 3, b"\x08\x03103"));
    wire.extend(frame(1, 5, 3, b"\x89")); // 204, no body
    wire.extend(frame(0, 0, 1, b"he"));
    wire.extend(frame(1, 4, 5, b"\x88\x0f\x0d\x013"));
    wire.extend(frame(0, 1, 5, b"xx")); // too short: one failed request
    wire.extend(frame(3, 0, 7, &7u32.to_be_bytes()));
    wire.extend(frame(1, 4, 9, b"\x88"));
    wire.extend(frame(1, 5, 9, b"")); // empty trailers
    wire.extend(frame(0, 9, 1, b"\x02llo\0\0"));
    wire.extend(frame(1, 4, 11, b"\x88\x0f\x0d\x011"));
    wire.extend(frame(0, 1, 11, b"x"));
    wire
}

#[test]
fn carry_matches_original_at_every_cut_and_following_chunk_width() {
    let wire = response_mix();
    for split in 0..=wire.len() {
        for width in [1, 2, 7, 8, 9, 16, 31, 64, 1460] {
            let (mut actual, mut reference) = pair(6);
            assert!(compare_step(&mut actual, &mut reference, &wire[..split]));
            assert!(compare_step(&mut actual, &mut reference, &[]));
            for chunk in wire[split..].chunks(width) {
                assert!(compare_step(&mut actual, &mut reference, chunk));
            }
            assert_eq!((actual.stats.completed, actual.stats.errors), (4, 2));
            assert_eq!(actual.hist.len(), 4);
            assert_eq!(actual.c.active(), 0);
        }
    }
}

#[test]
fn carry_retains_only_the_fragment_beside_a_large_complete_tail() {
    let mut t = Test::new(4096);
    let mut wire = Vec::new();
    for id in (1..t.c.next).step_by(2) {
        wire.extend(frame(1, 5, id, b"\x88"));
    }
    t.feed(&wire[..1]).unwrap();
    t.feed(&wire[1..]).unwrap();
    assert_eq!(
        (t.stats.completed, t.hist.len(), t.c.active()),
        (4096, 4096, 0)
    );
    assert_eq!(t.stats.errors, 0);
    assert!(t.c.input.is_empty());
    assert!(
        t.c.input.capacity() <= 64,
        "retained complete tail: {}",
        t.c.input.capacity()
    );
}

#[test]
fn carry_large_data_credit_and_following_partial_header_match_original() {
    let mut wire = frame(1, 4, 1, b"\x88");
    for _ in 0..34 {
        wire.extend(frame(0, 0, 1, &vec![42; MAX_FRAME]));
    }
    wire.extend(frame(0, 1, 1, b"last"));
    wire.extend(frame(1, 5, 3, b"\x88"));
    for width in [1, 8, 9, 1460, MAX_FRAME, MAX_FRAME + 9, 65536] {
        let (mut actual, mut reference) = pair(2);
        for chunk in wire.chunks(width) {
            // Compare complete accounting/flow-control after every receive;
            // the one-byte case deliberately exercises long partial payloads.
            assert!(compare_step(&mut actual, &mut reference, chunk));
        }
        assert_eq!(actual.stats.completed, 2);
        assert_eq!(actual.hist.len(), 2);
        assert_eq!(actual.c.output().len(), 26); // stream and connection credit
        assert!(actual.c.input.capacity() <= 2 * (MAX_FRAME + 9));
    }
}

#[test]
fn carry_preserves_error_order_and_never_completes_a_later_response() {
    let malformed = [
        frame(1, 4, 1, &vec![0; MAX_FRAME + 1]),
        frame(0, 1, 1, b"data before headers"),
        frame(1, 5, 1, b"\xff"),
        frame(3, 0, 1, b"short"),
        frame(6, 0, 0, b"short"),
        [frame(1, 0, 1, b"\x88"), frame(6, 0, 0, b"12345678")].concat(),
        [frame(1, 0, 1, b"\x88"), frame(9, 4, 3, b"")].concat(),
    ];
    for invalid in malformed {
        let wire = [invalid.clone(), frame(1, 5, 3, b"\x88")].concat();
        for split in 0..=invalid.len().min(48) {
            let (mut actual, mut reference) = pair(2);
            if compare_step(&mut actual, &mut reference, &wire[..split]) {
                assert!(!compare_step(&mut actual, &mut reference, &wire[split..]));
            }
            assert_eq!(actual.stats.completed, 0);
            actual.c.fail(&mut actual.stats);
            assert_eq!((actual.stats.errors, actual.hist.len()), (2, 0));
        }
    }
}

#[test]
fn carry_rejects_oversize_and_wrong_preface_as_soon_as_header_completes() {
    for header in [[0, 64, 1, 4, 0, 0, 0, 0, 0], [0, 0, 8, 6, 0, 0, 0, 0, 0]] {
        for split in 1..9 {
            let mut t = Test::new(0);
            t.c.ready = false;
            t.feed(&header[..split]).unwrap();
            assert!(t.feed(&header[split..]).is_err());
            assert_eq!((t.stats.completed, t.hist.len()), (0, 0));
        }
    }
}

#[test]
fn carry_truncated_data_reset_goaway_and_expiration_keep_exact_samples() {
    for action in [0, 1, 2] {
        let (mut actual, mut reference) = pair(3);
        let first = frame(1, 5, 1, b"\x88");
        assert!(compare_step(&mut actual, &mut reference, &first));
        let mut pending = frame(1, 4, 3, b"\x88");
        pending.extend(frame(0, 1, 3, b"partial"));
        let end = pending.len() - 1;
        assert!(compare_step(&mut actual, &mut reference, &pending[..end]));
        assert_eq!((actual.stats.completed, actual.hist.len()), (1, 1));
        if action == 0 {
            actual.now += Duration::from_secs(2);
            actual
                .c
                .expire(actual.now, Duration::from_secs(1), &mut actual.stats);
            assert_eq!((actual.stats.errors, actual.stats.timeouts), (2, 2));
        } else {
            assert!(compare_step(&mut actual, &mut reference, &pending[end..]));
            let wire = if action == 1 {
                frame(3, 0, 5, &8u32.to_be_bytes())
            } else {
                frame(7, 0, 0, &[0, 0, 0, 3, 0, 0, 0, 0])
            };
            assert!(compare_step(&mut actual, &mut reference, &wire));
            assert_eq!(
                (
                    actual.stats.completed,
                    actual.stats.errors,
                    actual.hist.len()
                ),
                (2, 1, 2)
            );
        }
        actual.c.fail(&mut actual.stats);
        assert_eq!(
            actual.stats.started,
            actual.stats.completed + actual.stats.errors
        );
        assert_eq!(actual.hist.len(), actual.stats.completed);
    }
}

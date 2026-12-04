use super::*;

const RESPONSE: &[u8] = b"\x88\x0f\x10\x0atext/plain\x0f\x0d\x0213";

fn split_headers(id: u32, end: bool, block: &[u8], split: usize) -> Vec<u8> {
    // Both padding and priority are outside the HPACK block.
    let mut first = vec![2, 0, 0, 0, 0, 0];
    first.extend_from_slice(&block[..split]);
    first.extend_from_slice(&[0, 0]);
    let mut wire = frame(1, 8 | 32 | u8::from(end), id, &first);
    wire.extend(frame(9, 4, id, &block[split..]));
    wire
}

fn large_block(len: usize) -> Vec<u8> {
    // 200 and one literal x field. At these lengths its value length uses
    // a four-byte HPACK integer; no dynamic entries or duplicated fields.
    assert!((16519..=MAX_HEADERS).contains(&len));
    let mut rest = len - 8 - 127;
    let mut block = vec![0x88, 0, 1, b'x', 127];
    while rest >= 128 {
        block.push((rest % 128) as u8 | 128);
        rest /= 128;
    }
    block.push(rest as u8);
    block.resize(len, b'x');
    assert_eq!(hpack::decode_response(&block).unwrap(), (Some(200), None));
    block
}

fn large_headers(id: u32, block: &[u8]) -> Vec<u8> {
    // Deliberately non-power-of-two growth: 10,000 -> 20,000 -> <=32,768.
    let mut wire = frame(1, 1, id, &block[..10000]);
    let chunks = block[10000..].chunks(10000);
    let count = chunks.len();
    for (i, chunk) in chunks.enumerate() {
        wire.extend(frame(9, if i + 1 == count { 4 } else { 0 }, id, chunk));
    }
    wire
}

#[test]
fn complete_headers_keep_assembly_storage_unallocated() {
    let mut t = Test::new(32);
    for id in (1..64).step_by(2) {
        t.feed(&frame(1, 5, id, b"\x88")).unwrap();
        assert_eq!(t.c.headers.block.capacity(), 0);
        assert!(t.c.headers.active.is_none());
    }
    assert_eq!(
        (t.stats.completed, t.stats.errors, t.hist.len()),
        (32, 0, 32)
    );
}

#[test]
fn repeated_continuations_reuse_storage_without_premature_completion() {
    let mut t = Test::new(32);
    let mut storage = None;
    t.now += Duration::from_micros(73);
    for id in (1..64).step_by(2) {
        t.feed(&split_headers(id, false, RESPONSE, 5)).unwrap();
        let current = (t.c.headers.block.as_ptr(), t.c.headers.block.capacity());
        assert!(current.1 >= RESPONSE.len());
        assert_eq!(*storage.get_or_insert(current), current);
        assert!(t.c.headers.block.is_empty());
        assert!(t.c.headers.active.is_none());
        let completed = t.stats.completed;
        t.feed(&frame(0, 0, id, b"hello")).unwrap();
        assert_eq!((t.stats.completed, t.hist.len()), (completed, completed));
        t.feed(&frame(0, 1, id, b" world!!")).unwrap();
    }
    assert_eq!(
        (t.stats.completed, t.stats.errors, t.hist.len()),
        (32, 0, 32)
    );
    assert_eq!((t.hist.min(), t.hist.max()), (73, 73));
}

#[test]
fn reuse_preserves_every_header_and_transport_split() {
    for header_split in 0..=RESPONSE.len() {
        let mut wire = split_headers(3, false, RESPONSE, header_split);
        wire.extend(frame(0, 0, 3, b"hello world!!"));
        wire.extend(split_headers(3, true, b"\x00\x01x\x01y", 2));
        wire.extend(split_headers(5, true, b"\x8d", 0));
        for tcp_split in 0..=wire.len() {
            let mut t = Test::new(3);
            t.now += Duration::from_micros(97);
            t.feed(&split_headers(1, true, b"\x88\xb6\xb6\xb6", 2))
                .unwrap();
            t.feed(&wire[..tcp_split]).unwrap();
            t.feed(&wire[tcp_split..]).unwrap();
            assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (3, 0, 3));
            assert_eq!((t.stats.statuses[2], t.stats.statuses[4]), (2, 1));
            assert_eq!((t.hist.min(), t.hist.max()), (97, 97));
            assert!(t.c.headers.active.is_none());
            assert!(t.c.headers.block.is_empty());
        }
    }
}

#[test]
fn alternating_sizes_bound_capacity_and_do_not_reuse_stale_bytes() {
    let mut t = Test::new(8);
    let mut saved = None;
    for (i, len) in [20000, MAX_HEADERS, 20001, MAX_HEADERS - 1]
        .into_iter()
        .enumerate()
    {
        let id = (i * 4 + 1) as u32;
        let block = large_block(len);
        let wire = large_headers(id, &block);
        for chunk in wire.chunks(4093) {
            t.feed(chunk).unwrap();
            assert!(t.c.headers.block.capacity() <= MAX_HEADERS);
        }
        assert!(t.c.headers.block.is_empty());
        if len == MAX_HEADERS {
            saved = Some(t.c.headers.block.as_ptr());
        }
        // A small status after a large block must not see its old suffix.
        t.feed(&split_headers(id + 2, true, b"\x8d", 0)).unwrap();
        if let Some(pointer) = saved {
            assert_eq!(t.c.headers.block.as_ptr(), pointer);
            assert_eq!(t.c.headers.block.capacity(), MAX_HEADERS);
        }
    }
    assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (8, 0, 8));
    assert_eq!((t.stats.statuses[2], t.stats.statuses[4]), (4, 4));
}

#[test]
fn maximum_block_accepts_empty_continuation_but_rejects_one_extra_byte() {
    let block = large_block(MAX_HEADERS);
    for extra in [false, true] {
        let mut t = Test::new(1);
        t.feed(&frame(1, 1, 1, &block[..MAX_FRAME])).unwrap();
        t.feed(&frame(9, 0, 1, &block[MAX_FRAME..])).unwrap();
        assert_eq!(t.c.headers.block.len(), MAX_HEADERS);
        assert!(t.c.headers.block.capacity() <= MAX_HEADERS);
        assert_eq!((t.stats.completed, t.hist.len()), (0, 0));
        let result = t.feed(&frame(9, 4, 1, if extra { &[0xb6] } else { &[] }));
        if extra {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("headers too large")
            );
            t.c.fail(&mut t.stats);
            assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (0, 1, 0));
        } else {
            result.unwrap();
            assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 0, 1));
            assert!(t.c.headers.block.is_empty());
        }
    }
}

#[test]
fn reusable_storage_does_not_allow_interleaving_or_wrong_streams() {
    for bad in [
        frame(1, 5, 5, b"\x88"),
        frame(9, 4, 5, b"\x88"),
        frame(0, 1, 3, b""),
        frame(3, 0, 3, &8u32.to_be_bytes()),
        frame(6, 0, 0, &[0; 8]),
        frame(7, 0, 0, &[0; 8]),
    ] {
        let mut t = Test::new(3);
        t.feed(&split_headers(1, true, b"\x88", 0)).unwrap();
        t.feed(&frame(1, 1, 3, b"\x88")).unwrap();
        assert!(t.feed(&bad).is_err());
        t.c.fail(&mut t.stats);
        assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 2, 1));
    }
    let mut t = Test::new(2);
    t.feed(&split_headers(1, true, b"\x88", 0)).unwrap();
    assert!(t.feed(&frame(9, 4, 3, b"\x88")).is_err());
}

#[test]
fn malformed_tail_after_reuse_is_still_fatal() {
    for block in [
        b"\x88\xbe".as_slice(),
        b"\x88\x00",
        b"\x88\x88",
        b"\x21\x88",
    ] {
        let mut t = Test::new(2);
        t.feed(&split_headers(1, true, b"\x88\xb6\xb6\xb6", 1))
            .unwrap();
        assert!(t.feed(&split_headers(3, true, block, 1)).is_err());
        assert_eq!(t.c.headers.block.capacity(), 0); // fatal decode releases storage
        t.c.fail(&mut t.stats);
        assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 1, 1));
    }
}

#[test]
fn interim_bodyless_trailers_and_local_rejections_reuse_independent_blocks() {
    let mut t = Test::new(5);
    t.feed(&split_headers(1, false, b"\x20\x08\x03103", 2))
        .unwrap();
    t.feed(&split_headers(1, false, RESPONSE, 3)).unwrap();
    t.feed(&frame(0, 0, 1, b"hello world!!")).unwrap();
    t.feed(&split_headers(1, true, b"\x00\x01x\x01y", 1))
        .unwrap();
    t.feed(&split_headers(3, true, b"\x89", 0)).unwrap(); // valid 204
    t.feed(&split_headers(5, true, b"\x8b\x0f\x0d\x0213", 2))
        .unwrap(); // 304
    t.feed(&split_headers(7, true, b"\x89\x0f\x0d\x010", 2))
        .unwrap(); // invalid 204
    t.feed(&split_headers(9, false, RESPONSE, 2)).unwrap();
    t.feed(&frame(0, 1, 9, b"short")).unwrap(); // truncated body
    assert_eq!(
        (t.stats.started, t.stats.completed, t.stats.errors),
        (5, 3, 2)
    );
    assert_eq!((t.hist.len(), t.c.active()), (3, 0));
    assert_eq!((t.stats.statuses[2], t.stats.statuses[3]), (2, 1));
    assert!(t.c.headers.block.is_empty());
    assert!(t.c.headers.block.capacity() > 0);
    assert_eq!(t.c.output(), frame(3, 0, 7, &1u32.to_be_bytes()));
}

#[test]
fn expiration_during_assembly_requires_the_late_tail_without_a_sample() {
    let mut t = Test::new(1);
    t.feed(&frame(1, 1, 1, b"\x88")).unwrap();
    t.now += Duration::from_secs(1);
    t.c.expire(t.now, Duration::from_secs(1), &mut t.stats);
    assert_eq!((t.stats.errors, t.stats.timeouts), (1, 1));
    // A timed-out stream's header block must still be decoded in full.
    t.feed(&frame(9, 4, 1, b"\xb6")).unwrap();
    t.feed(&frame(3, 0, 1, &8u32.to_be_bytes())).unwrap();
    t.clear();
    t.c.start(b"\x82\x86\x84", 1, t.now, &mut t.stats);
    t.clear();
    t.now += Duration::from_micros(43);
    t.feed(&split_headers(3, true, b"\x88", 0)).unwrap();
    assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 1, 1));
    assert_eq!((t.hist.min(), t.hist.max()), (43, 43));
    t.c.fail(&mut t.stats);
    assert_eq!(t.stats.errors, 1);
}

#[test]
fn reset_and_goaway_after_assembly_do_not_recomplete_streams() {
    let mut t = Test::new(3);
    t.feed(&split_headers(1, false, RESPONSE, 4)).unwrap();
    t.feed(&frame(3, 0, 1, &8u32.to_be_bytes())).unwrap();
    t.feed(&split_headers(1, true, b"\x88", 0)).unwrap();
    t.feed(&frame(7, 0, 0, &[0, 0, 0, 3, 0, 0, 0, 0])).unwrap();
    t.feed(&split_headers(5, true, b"\x88", 0)).unwrap();
    t.feed(&split_headers(3, true, b"\x88", 0)).unwrap();
    assert!(t.c.retired());
    assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 2, 1));
}

#[test]
fn stream_local_rejection_with_retained_storage_keeps_output_bounded() {
    let mut t = Test::new(2);
    t.feed(&split_headers(1, true, b"\x88", 0)).unwrap();
    t.c.output.resize(MAX_OUTPUT, 0);
    t.feed(&split_headers(3, true, b"\x89\x0f\x0d\x010", 1))
        .unwrap();
    assert!(t.c.retired());
    assert_eq!(t.c.output.len(), MAX_OUTPUT);
    assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (1, 1, 1));
    assert!(t.c.headers.block.is_empty());
}

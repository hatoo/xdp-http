use super::*;

// Independently encoded by python-hpack: indexed/literal names and Huffman
// names/values must enforce the same response semantics.
const LENGTHS: [&[u8]; 4] = [
    b"\x0f\x0d\x010",
    b"\x00\x0econtent-length\x0213",
    b"\x00\x8a\x21\xea\x49\x6a\x4a\xd4\x16\xa9\x93\x3f\x81\x07",
    b"\x0f\x0d\x82\x0b\x3f",
];

fn headers(block: &[u8], end: bool, split: usize) -> Vec<u8> {
    // Padding and priority bytes do not belong to the HPACK block.
    let mut payload = vec![2, 0, 0, 0, 0, 0];
    payload.extend_from_slice(&block[..split]);
    payload.extend_from_slice(&[0, 0]);
    let mut bytes = frame(1, 8 | 32 | u8::from(end), 1, &payload);
    bytes.extend(frame(9, 4, 1, &block[split..]));
    bytes
}

#[test]
fn forbidden_lengths_are_stream_local_across_header_and_transport_splits() {
    for scenario in 0..3 {
        for length in LENGTHS {
            let mut block = match scenario {
                0 => b"\x08\x03103".to_vec(),
                1 => b"\x89".to_vec(),
                _ => Vec::new(),
            };
            block.extend_from_slice(length);
            for header_split in 0..=block.len() {
                let mut bytes = Vec::new();
                if scenario == 2 {
                    bytes.extend(frame(1, 4, 1, b"\x88\x0f\x0d\x0213"));
                    bytes.extend(frame(0, 8, 1, b"\x02hello world!!\0\0"));
                }
                bytes.extend(headers(&block, scenario != 0, header_split));
                // Already queued frames on a rejected stream must not sample
                // it, double count it, or suppress the adjacent good stream.
                if scenario == 0 {
                    bytes.extend(frame(1, 5, 1, b"\x88"));
                }
                bytes.extend(frame(0, 1, 1, b"late"));
                bytes.extend(frame(3, 0, 1, &8u32.to_be_bytes()));
                bytes.extend(frame(1, 5, 3, b"\x88"));
                for split in 0..=bytes.len() {
                    let mut t = Test::new(2);
                    t.now += Duration::from_micros(123);
                    t.feed(&bytes[..split]).unwrap();
                    t.feed(&bytes[split..]).unwrap();
                    assert_eq!(
                        (t.stats.started, t.stats.completed, t.stats.errors),
                        (2, 1, 1)
                    );
                    assert_eq!((t.c.active(), t.stats.timeouts, t.hist.len()), (0, 0, 1));
                    assert_eq!(t.stats.statuses.iter().sum::<u64>(), 1);
                    assert_eq!(t.hist.min(), 123);
                    assert_eq!(t.c.output(), frame(3, 0, 1, &1u32.to_be_bytes()));
                }
            }
        }
    }
}

#[test]
fn valid_bodyless_and_interim_trailer_responses_keep_exact_samples() {
    let mut bytes = frame(1, 5, 1, b"\x89"); // 204, no length
    bytes.extend(frame(1, 4, 3, b"\x8b\x0f\x0d\x0213")); // 304 representation length
    bytes.extend(frame(0, 9, 3, b"\x02\0\0")); // padding is not content
    bytes.extend(frame(1, 4, 5, b"\x08\x03103"));
    bytes.extend(frame(1, 4, 5, b"\x88\x0f\x0d\x0213"));
    bytes.extend(frame(0, 8, 5, b"\x02hello world!!\0\0"));
    bytes.extend(frame(1, 5, 5, b"\x00\x01x\x01y"));
    for split in 0..=bytes.len() {
        let mut t = Test::new(3);
        t.feed(&bytes[..split]).unwrap();
        t.feed(&bytes[split..]).unwrap();
        assert_eq!(
            (t.stats.started, t.stats.completed, t.stats.errors),
            (3, 3, 0)
        );
        assert_eq!((t.c.active(), t.hist.len()), (0, 3));
        assert_eq!((t.stats.statuses[2], t.stats.statuses[3]), (2, 1));
    }
}

#[test]
fn rejection_reset_expiration_and_connection_failure_do_not_double_count() {
    let mut t = Test::new(3);
    t.feed(&frame(1, 5, 1, b"\x89\x0f\x0d\x010")).unwrap();
    t.feed(&frame(3, 0, 3, &7u32.to_be_bytes())).unwrap();
    t.c.expire(
        t.now + Duration::from_secs(2),
        Duration::from_secs(1),
        &mut t.stats,
    );
    t.feed(&frame(1, 5, 1, b"\x89\x0f\x0d\x010")).unwrap();
    t.c.fail(&mut t.stats);
    assert_eq!(
        (t.stats.started, t.stats.completed, t.stats.errors),
        (3, 0, 3)
    );
    assert_eq!((t.stats.timeouts, t.hist.len(), t.c.active()), (1, 0, 0));
}

#[test]
fn forbidden_length_does_not_skip_later_compression_errors() {
    for closed in [false, true] {
        let mut t = Test::new(2);
        if closed {
            t.feed(&frame(3, 0, 1, &8u32.to_be_bytes())).unwrap();
        }
        assert!(t.feed(&frame(1, 5, 1, b"\x89\x0f\x0d\x010\xbe")).is_err());
        t.c.fail(&mut t.stats);
        assert_eq!((t.stats.completed, t.stats.errors, t.hist.len()), (0, 2, 0));
    }
}

#[test]
fn forbidden_length_rejection_keeps_output_bounded() {
    let mut t = Test::new(1);
    t.c.output.resize(MAX_OUTPUT, 0);
    t.feed(&frame(1, 5, 1, b"\x89\x0f\x0d\x010")).unwrap();
    assert!(t.c.retired());
    assert_eq!(t.c.output.len(), MAX_OUTPUT);
    assert_eq!((t.stats.errors, t.stats.completed, t.hist.len()), (1, 0, 0));
}

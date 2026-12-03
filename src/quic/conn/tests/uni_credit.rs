//! Peer credit must reach both request streams and local control streams.
use super::*;

fn fixture(initial: u64) -> Connection {
    let mut conn = client();
    conn.params.initial_max_streams_uni = 3;
    conn.params.initial_max_stream_data_uni = initial;
    conn.params.initial_max_stream_data_bidi_remote = initial;
    conn.max_streams_bidi = 4;
    conn.max_data_peer = 100;
    conn
}

fn grant(conn: &mut Connection, id: u64, limit: u64) {
    conn.handle_frame(
        Space::Data,
        Frame::MaxStreamData { id, limit },
        Instant::now(),
    )
    .unwrap();
}

fn emit(conn: &mut Connection, id: u64, offset: u64, bytes: &[u8], fin: bool) -> SentFrame {
    let mut out = vec![0xaa; 7];
    let mut frames = Vec::new();
    conn.fill_data_payload(&mut out, 1200, 7, &mut frames, false)
        .unwrap();
    assert_eq!(
        frame::Iter::new(&out[7..])
            .map(Result::unwrap)
            .collect::<Vec<_>>(),
        vec![Frame::Stream {
            id,
            offset,
            data: bytes,
            fin
        }]
    );
    let expected = SentFrame::Stream {
        id,
        offset,
        len: bytes.len(),
        fin,
    };
    assert_eq!(frames, vec![expected]);
    expected
}

fn empty(conn: &mut Connection) {
    let mut out = Vec::new();
    let mut frames = Vec::new();
    conn.fill_data_payload(&mut out, 1200, 0, &mut frames, false)
        .unwrap();
    assert!(out.is_empty());
    assert!(frames.is_empty());
}

#[test]
fn uni_credit_resumes_each_partial_prelude_after_zero_or_tiny_initial_limit() {
    let preludes = [
        crate::http3::proto::control_stream_prelude(),
        vec![2],
        vec![3],
    ];
    for initial in [0, 1, 2] {
        let mut conn = fixture(initial);
        let mut total = 0;
        for prelude in &preludes {
            let id = conn.open_uni().unwrap();
            let first = prelude.len().min(initial as usize);
            assert_eq!(conn.write(id, prelude), first);
            if first != 0 {
                let sent = emit(&mut conn, id, 0, &prelude[..first], false);
                conn.on_frame_acked(sent);
            }
            assert_eq!(conn.write(id, &prelude[first..]), 0);
            empty(&mut conn);
            grant(&mut conn, id, 32);
            assert_eq!(conn.write(id, &prelude[first..]), prelude.len() - first);
            if first < prelude.len() {
                let sent = emit(&mut conn, id, first as u64, &prelude[first..], false);
                conn.on_frame_acked(sent);
            }
            total += prelude.len() as u64;
            assert_eq!(conn.data_sent, total);
            assert!(
                !conn.send_mut(id).unwrap().is_settled(),
                "critical streams stay open"
            );
            empty(&mut conn);
        }
    }
}

#[test]
fn uni_credit_is_monotonic_and_appends_at_acknowledged_offset() {
    for uni in [false, true] {
        let mut conn = fixture(1);
        let id = if uni { conn.open_uni() } else { conn.open_bi() }.unwrap();
        assert_eq!(conn.write(id, b"abcd"), 1);
        let sent = emit(&mut conn, id, 0, b"a", false);
        conn.on_frame_acked(sent);
        for limit in [4, 4, 0, 2, 1] {
            grant(&mut conn, id, limit);
        }
        assert_eq!(conn.send_mut(id).unwrap().writable(), 3);
        assert_eq!(conn.write(id, b"bcde"), 3);
        let sent = emit(&mut conn, id, 1, b"bcd", false);
        conn.on_frame_acked(sent);
        assert_eq!(conn.write(id, b"e"), 0);
        grant(&mut conn, id, 5);
        assert_eq!(conn.write(id, b"e"), 1);
        conn.finish(id);
        let sent = emit(&mut conn, id, 4, b"e", true);
        conn.on_frame_acked(sent);
        assert!(conn.send_mut(id).unwrap().is_settled());
        assert_eq!(conn.data_sent, 5);
        empty(&mut conn);
    }
}

#[test]
fn uni_credit_does_not_bypass_max_data_or_charge_retransmissions_twice() {
    for uni in [false, true] {
        let mut conn = fixture(1);
        conn.max_data_peer = 1;
        let id = if uni { conn.open_uni() } else { conn.open_bi() }.unwrap();
        assert_eq!(conn.write(id, b"abc"), 1);
        let first = emit(&mut conn, id, 0, b"a", false);
        grant(&mut conn, id, 3);
        assert_eq!(conn.write(id, b"bc"), 2);
        empty(&mut conn);
        conn.on_frame_lost(Space::Data, first);
        assert_eq!(emit(&mut conn, id, 0, b"a", false), first);
        assert_eq!(conn.data_sent, 1);
        conn.on_frame_acked(first);
        empty(&mut conn);
        conn.handle_frame(Space::Data, Frame::MaxData(3), Instant::now())
            .unwrap();
        let rest = emit(&mut conn, id, 1, b"bc", false);
        conn.on_frame_acked(rest);
        // Late duplicate losses and stale stream/connection grants cannot replay ACKed bytes.
        conn.on_frame_lost(Space::Data, first);
        conn.on_frame_lost(Space::Data, rest);
        grant(&mut conn, id, 1);
        conn.handle_frame(Space::Data, Frame::MaxData(1), Instant::now())
            .unwrap();
        empty(&mut conn);
        assert_eq!(conn.data_sent, 3);
    }
}

#[test]
fn uni_credit_after_stop_sending_does_not_revive_data() {
    let mut conn = fixture(1);
    let id = conn.open_uni().unwrap();
    assert_eq!(conn.write(id, b"abc"), 1);
    let sent = emit(&mut conn, id, 0, b"a", false);
    conn.on_stop_sending(id, 0x10c);
    grant(&mut conn, id, 32);
    assert_eq!(conn.write(id, b"bc"), 0);
    conn.on_frame_lost(Space::Data, sent);
    assert!(conn.send_mut(id).unwrap().next_send(1200, 100).is_none());
    assert_eq!(conn.reset_pending, vec![(id, 0x10c, 1)]);
    assert_eq!(conn.data_sent, 1);
}

#[test]
fn uni_credit_unknown_and_receive_only_streams_do_not_change_send_limits() {
    let mut conn = fixture(0);
    let id = conn.open_uni().unwrap();
    conn.on_stream(3, 0, b"x", false).unwrap();
    for other in [0, 1, 3, 6, 7, 10, 100] {
        grant(&mut conn, other, 999);
    }
    assert_eq!(conn.send_mut(id).unwrap().writable(), 0);
    assert_eq!(conn.local_uni.len(), 1);
    assert!(conn.send_queue.is_empty());
    empty(&mut conn);
}

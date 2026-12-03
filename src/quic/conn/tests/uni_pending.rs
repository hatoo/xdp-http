//! Adapted from hatoo/shb bad6d2b; wire assertions also run against xdp baseline.
//! Local uni work survives deferral and wakes again after the stream drains.
use super::*;

fn fixture() -> Connection {
    let mut conn = client();
    conn.params.initial_max_streams_uni = 3;
    conn.params.initial_max_stream_data_uni = 100;
    conn.max_data_peer = 100;
    conn
}

fn flush(conn: &mut Connection, budget: usize, congested: bool) -> Vec<SentFrame> {
    let mut out = vec![0xaa; 13];
    let mut frames = Vec::new();
    conn.fill_data_payload(&mut out, budget, 13, &mut frames, congested)
        .unwrap();
    assert!(out.len() - 13 <= budget);
    let wire: Vec<_> = frame::Iter::new(&out[13..])
        .map(|f| match f.unwrap() {
            Frame::Stream {
                id,
                offset,
                data,
                fin,
            } => {
                assert!(data.iter().all(|b| *b == id as u8));
                SentFrame::Stream {
                    id,
                    offset,
                    len: data.len(),
                    fin,
                }
            }
            other => panic!("unexpected frame: {other:?}"),
        })
        .collect();
    assert_eq!(wire, frames);
    frames
}

fn data(id: u64, offset: u64, len: usize, fin: bool) -> SentFrame {
    SentFrame::Stream {
        id,
        offset,
        len,
        fin,
    }
}

#[test]
fn uni_pending_later_writes_and_empty_fin_wake_drained_streams() {
    let mut conn = fixture();
    let id = conn.open_uni().unwrap();
    assert!(flush(&mut conn, 1200, false).is_empty());
    assert_eq!(conn.write(id, &[id as u8; 3]), 3);
    assert_eq!(flush(&mut conn, 1200, false), [data(id, 0, 3, false)]);
    assert_eq!(conn.write(id, &[id as u8; 2]), 2);
    assert_eq!(flush(&mut conn, 1200, false), [data(id, 3, 2, false)]);
    conn.finish(id);
    assert_eq!(flush(&mut conn, 1200, false), [data(id, 5, 0, true)]);

    let empty = conn.open_uni().unwrap();
    conn.finish(empty);
    assert_eq!(flush(&mut conn, 16, false), [data(empty, 0, 0, true)]);
    assert_eq!(conn.data_sent, 5);
}

#[test]
fn uni_pending_keeps_unvisited_streams_when_packet_room_runs_out() {
    let mut conn = fixture();
    let ids: Vec<_> = (0..3).map(|_| conn.open_uni().unwrap()).collect();
    for &id in &ids {
        assert_eq!(conn.write(id, &[id as u8; 7]), 7);
        conn.finish(id);
    }
    for budget in [0, 15, 16] {
        assert!(flush(&mut conn, budget, false).is_empty());
    }
    for &id in &ids {
        assert_eq!(flush(&mut conn, 23, false), [data(id, 0, 7, true)]);
    }
    assert!(flush(&mut conn, 1200, false).is_empty());
    assert_eq!(conn.data_sent, 21);
}

#[test]
fn uni_pending_survives_congestion_partial_sends_and_zero_credit() {
    let mut conn = fixture();
    let id = conn.open_uni().unwrap();
    assert_eq!(conn.write(id, &[id as u8; 7]), 7);
    conn.finish(id);
    for budget in [0, 1200] {
        assert!(flush(&mut conn, budget, true).is_empty());
    }
    assert_eq!(flush(&mut conn, 18, false), [data(id, 0, 2, false)]);
    conn.max_data_peer = 2;
    for limit in [2, 1, 2] {
        conn.handle_frame(Space::Data, Frame::MaxData(limit), Instant::now())
            .unwrap();
        assert!(flush(&mut conn, 1200, false).is_empty());
    }
    conn.handle_frame(Space::Data, Frame::MaxData(7), Instant::now())
        .unwrap();
    assert_eq!(flush(&mut conn, 1200, false), [data(id, 2, 5, true)]);
    assert_eq!(conn.data_sent, 7);
}

#[test]
fn uni_pending_loss_wakes_drained_data_and_fin_without_new_credit() {
    let mut conn = fixture();
    let id = conn.open_uni().unwrap();
    conn.max_data_peer = 3;
    assert_eq!(conn.write(id, &[id as u8; 3]), 3);
    conn.finish(id);
    let original = flush(&mut conn, 1200, false)[0];
    conn.on_frame_lost(Space::Data, original);
    assert_eq!(flush(&mut conn, 1200, false), [data(id, 0, 3, false)]);
    let fin = flush(&mut conn, 16, false)[0];
    assert_eq!(fin, data(id, 3, 0, true));
    conn.on_frame_lost(Space::Data, fin);
    assert_eq!(flush(&mut conn, 16, false), [fin]);
    assert_eq!(conn.data_sent, 3, "retries consume no new credit");
    conn.on_frame_acked(original);
    assert!(conn.send_mut(id).unwrap().is_settled());
}

#[test]
fn uni_pending_late_ack_cancels_a_woken_retry() {
    let mut conn = fixture();
    let id = conn.open_uni().unwrap();
    assert_eq!(conn.write(id, &[id as u8; 3]), 3);
    conn.finish(id);
    let original = flush(&mut conn, 1200, false)[0];
    conn.on_frame_lost(Space::Data, original);
    conn.on_frame_acked(original);
    assert!(flush(&mut conn, 1200, false).is_empty());
    // Repeated loss notifications for acknowledged bytes cannot resurrect them.
    conn.on_frame_lost(Space::Data, original);
    assert!(flush(&mut conn, 1200, false).is_empty());
}

#[test]
fn uni_pending_pto_probe_ack_reveals_loss_and_wakes_idle_control_stream() {
    let mut conn = fixture();
    conn.handshake_done = true;
    conn.handshake_acked = true;
    conn.idle_deadline = None;
    let now = Instant::now();
    let id = conn.open_uni().unwrap();
    assert_eq!(conn.write(id, &[id as u8; 3]), 3);
    let original = flush(&mut conn, 1200, false)[0];
    let mut packet = lost_packet(0, now);
    packet.frames.push(original);
    conn.spaces[Space::Data as usize].sent.push(packet);
    let timeout = conn.poll_timeout().unwrap();
    conn.handle_timeout(timeout);
    assert_eq!(
        (conn.pto_count, conn.pto_probes, conn.pto_space),
        (1, 2, Space::Data)
    );
    let mut out = Vec::new();
    let mut frames = Vec::new();
    conn.fill_payload(Space::Data, timeout, &mut out, 1200, &mut frames, false)
        .unwrap();
    assert_eq!(frames, [SentFrame::Ping]);
    let mut probe = lost_packet(1, timeout);
    probe.frames = frames;
    conn.spaces[Space::Data as usize].sent.push(probe);
    conn.on_ack(
        Space::Data,
        1,
        0,
        0,
        &[],
        timeout + Duration::from_millis(1),
    )
    .unwrap();
    assert_eq!(flush(&mut conn, 1200, false), [data(id, 0, 3, false)]);
    assert_eq!(conn.data_sent, 3);
}

#[test]
fn uni_pending_reset_cancels_queued_and_late_loss_data() {
    let mut conn = fixture();
    let id = conn.open_uni().unwrap();
    assert_eq!(conn.write(id, &[id as u8; 7]), 7);
    let original = flush(&mut conn, 18, false)[0];
    conn.on_stop_sending(id, 0x10c);
    let mut out = Vec::new();
    let mut frames = Vec::new();
    conn.fill_data_payload(&mut out, 1200, 0, &mut frames, false)
        .unwrap();
    assert_eq!(
        frames,
        [SentFrame::ResetStream {
            id,
            error: 0x10c,
            final_size: 2
        }]
    );
    conn.on_frame_lost(Space::Data, original);
    assert!(flush(&mut conn, 1200, false).is_empty());
    assert_eq!(conn.write(id, &[id as u8; 2]), 0);
    conn.finish(id);
    assert!(flush(&mut conn, 1200, false).is_empty());
    assert_eq!(conn.data_sent, 2);
    conn.on_frame_acked(frames[0]);
    assert!(conn.send_mut(id).unwrap().is_settled());
}

#[test]
fn uni_pending_initial_stream_credit_bounds_partial_preludes() {
    for limit in [0, 1, 2, 12] {
        let mut conn = fixture();
        conn.params.initial_max_stream_data_uni = limit;
        let prelude = crate::http3::proto::control_stream_prelude();
        let id = conn.open_uni().unwrap();
        let n = conn.write(id, &prelude);
        assert_eq!(n, prelude.len().min(limit as usize));
        let mut out = Vec::new();
        let mut sent = Vec::new();
        conn.fill_data_payload(&mut out, 1200, 0, &mut sent, false)
            .unwrap();
        let mut body = Vec::new();
        for f in frame::Iter::new(&out) {
            if let Frame::Stream {
                id: got,
                offset,
                data,
                fin,
            } = f.unwrap()
            {
                assert_eq!((got, offset, fin), (id, 0, false));
                body.extend_from_slice(data);
            } else {
                panic!("unexpected frame");
            }
        }
        assert_eq!(body, prelude[..n]);
        assert_eq!(conn.data_sent, n as u64);
        assert_eq!(conn.write(id, &prelude[n..]), 0);
    }
}

#[test]
fn uni_pending_reconnect_starts_with_independent_control_streams() {
    for _ in 0..3 {
        let mut conn = fixture();
        let id = conn.open_uni().unwrap();
        assert_eq!(id, 2);
        assert_eq!(conn.write(id, &[id as u8; 3]), 3);
        assert_eq!(flush(&mut conn, 1200, false), [data(id, 0, 3, false)]);
        assert!(flush(&mut conn, 1200, false).is_empty());
        conn.close(0, b"done");
        assert!(conn.closed.is_some());
    }
}

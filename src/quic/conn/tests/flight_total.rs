use super::*;

#[test]
fn encrypted_data_flight_blocks_then_reopens_without_charging_ack_only_packets() {
    let mut conn = client();
    conn.test_data_sender(1 << 20, false);
    conn.test_send_limits(2, 1 << 20);
    let now = Instant::now();
    let mut out = Vec::new();
    assert_eq!(conn.send_oneshot(b"request one"), Some((0, 11)));
    let first = conn.poll_transmit(now, &mut out, None).unwrap();
    assert!(first > 11);
    assert_eq!(
        conn.spaces[Space::Data as usize].sent.bytes_in_flight(),
        first
    );
    conn.congestion.window = first;
    assert_eq!(conn.send_oneshot(b"request two"), Some((4, 11)));
    out.clear();
    assert_eq!(conn.poll_transmit(now, &mut out, None).unwrap(), 0);
    conn.spaces[Space::Data as usize].ack.record(100, true, now);
    assert!(conn.poll_transmit(now, &mut out, None).unwrap() > 0);
    assert_eq!(
        conn.spaces[Space::Data as usize].sent.bytes_in_flight(),
        first
    );
    conn.on_ack(Space::Data, 0, 0, 0, &[], now + Duration::from_millis(1))
        .unwrap();
    assert_eq!(conn.spaces[Space::Data as usize].sent.bytes_in_flight(), 0);
    out.clear();
    let second = conn
        .poll_transmit(now + Duration::from_millis(1), &mut out, None)
        .unwrap();
    assert!(second > 11);
    assert_eq!(
        conn.spaces[Space::Data as usize].sent.bytes_in_flight(),
        second
    );
    conn.on_ack(Space::Data, 2, 0, 2, &[], now + Duration::from_millis(2))
        .unwrap();
    assert_eq!(conn.spaces[Space::Data as usize].sent.bytes_in_flight(), 0);
}

#[test]
fn encrypted_handshake_flight_is_discarded_with_its_keys() {
    let mut conn = client();
    let now = Instant::now();
    let mut out = Vec::new();
    let initial = conn.poll_transmit(now, &mut out, None).unwrap();
    assert_eq!(initial, 1200);
    assert_eq!(
        conn.spaces[Space::Initial as usize].sent.bytes_in_flight(),
        initial
    );
    with_handshake_keys(&mut conn);
    conn.spaces[Space::Handshake as usize]
        .crypto_out
        .extend_from_slice(b"Finished");
    out.clear();
    let handshake = conn
        .poll_transmit(now + Duration::from_millis(1), &mut out, None)
        .unwrap();
    assert!(handshake > 0);
    assert_eq!(out[0] & 0xf0, 0xe0);
    assert!(conn.spaces[Space::Initial as usize].keys.is_none());
    assert_eq!(
        conn.spaces[Space::Initial as usize].sent.bytes_in_flight(),
        0
    );
    assert_eq!(
        conn.spaces[Space::Handshake as usize]
            .sent
            .bytes_in_flight(),
        handshake
    );
    conn.discard_space(Space::Handshake);
    assert_eq!(
        conn.spaces[Space::Handshake as usize]
            .sent
            .bytes_in_flight(),
        0
    );
    assert!(
        !conn.spaces[Space::Handshake as usize]
            .sent
            .any_ack_eliciting()
    );
    assert_eq!(
        client()
            .spaces
            .iter()
            .map(|s| s.sent.bytes_in_flight())
            .sum::<usize>(),
        0
    );
}

#[test]
fn discard_only_removes_its_own_space_and_late_ack_does_not_change_credit() {
    let mut conn = client();
    let now = Instant::now();
    for (i, space) in Space::ALL.into_iter().enumerate() {
        for number in 0..4 {
            conn.spaces[space as usize].sent.push(SentPacket {
                number,
                time_sent: now,
                size: (i + 1) * 100,
                ack_eliciting: number % 2 == 0,
                ack_largest: None,
                frames: Vec::new(),
            });
        }
    }
    let totals = |conn: &Connection| conn.spaces.each_ref().map(|s| s.sent.bytes_in_flight());
    assert_eq!(totals(&conn), [200, 400, 600]);
    conn.discard_space(Space::Initial);
    assert_eq!(totals(&conn), [0, 400, 600]);
    conn.on_ack(Space::Initial, 3, 0, 3, &[], now).unwrap();
    assert_eq!(totals(&conn), [0, 400, 600]);
    // ACK the newest ACK-only packet: packet 0 is lost by threshold, leaving
    // packet 2 in flight. The duplicate cannot charge the loss twice.
    for _ in 0..2 {
        conn.on_ack(Space::Data, 3, 0, 0, &[], now).unwrap();
        assert_eq!(totals(&conn), [0, 400, 300]);
    }
    conn.on_ack(Space::Data, 2, 0, 2, &[], now).unwrap();
    assert_eq!(totals(&conn), [0, 400, 0]);
    conn.discard_space(Space::Handshake);
    assert_eq!(totals(&conn), [0, 0, 0]);
}

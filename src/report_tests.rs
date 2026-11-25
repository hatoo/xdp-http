use super::*;

fn report(completed: u64, samples: &[u64]) -> Report {
    let mut histogram = Histogram::new(3).unwrap();
    for &value in samples {
        histogram.record(value).unwrap();
    }
    Report {
        stats: Stats {
            started: completed,
            completed,
            statuses: [0, 0, completed, 0, 0, 0],
            ..Stats::default()
        },
        histogram,
        elapsed: 1.0,
        forwarded: 0,
        dropped: 0,
    }
}

fn fields(output: &[u8]) -> std::collections::BTreeMap<&str, &str> {
    std::str::from_utf8(output)
        .unwrap()
        .lines()
        .map(|line| line.split_once(": ").unwrap())
        .collect()
}

#[test]
fn report_merges_all_samples_and_preserves_empty_workers_and_percentiles() {
    let mut reports = [
        report(0, &[]),
        report(3, &[30, 1, 10]),
        report(2, &[20, 10]),
    ];
    reports[0].stats.started = 2;
    reports[0].stats.errors = 2;
    reports[0].stats.timeouts = 1;
    reports[0].stats.connect_errors = 3;
    reports[1].stats.bytes = 100;
    reports[2].stats.bytes = 200;
    reports[1].forwarded = 4;
    reports[2].forwarded = 5;
    reports[2].dropped = 1;
    reports[2].elapsed = 2.0;
    let before: Vec<_> = reports.iter().map(|r| r.histogram.clone()).collect();
    let mut output = Vec::new();
    write_report(&mut output, &reports).unwrap();
    let values = fields(&output);
    for (key, value) in [
        ("worker_0_started", "2"),
        ("worker_0_completed", "0"),
        ("worker_0_latency_samples", "0"),
        ("worker_1_latency_samples", "3"),
        ("worker_2_latency_samples", "2"),
        ("latency_samples", "5"),
        ("completed", "5"),
        ("started", "7"),
        ("request_errors", "2"),
        ("connect_errors", "3"),
        ("timeouts", "1"),
        ("status_2xx", "5"),
        ("response_bytes", "300"),
        ("forwarded_packets", "9"),
        ("dispatch_drops", "1"),
        ("threads", "3"),
        ("elapsed_seconds", "2.000"),
        ("rps", "2.50"),
        ("latency_us", "mean=14.2 p50=10 p95=30 p99=30 max=30"),
    ] {
        assert_eq!(values[key], value, "{key}");
    }
    for (r, histogram) in reports.iter().zip(before) {
        assert_eq!(r.histogram, histogram);
    }
}

#[test]
fn report_rejects_missing_extra_and_cancelling_samples_before_output() {
    for reports in [
        vec![report(2, &[10])],
        vec![report(1, &[10, 20])],
        vec![report(0, &[10])],
        vec![report(2, &[10]), report(1, &[10, 20])],
        vec![report(1, &[10]), report(2, &[20])],
    ] {
        let mut output = Vec::new();
        let message = write_report(&mut output, &reports).unwrap_err().to_string();
        assert!(message.contains("latency samples"), "{message}");
        assert!(message.contains("completed responses"), "{message}");
        assert!(output.is_empty(), "partial report escaped validation");
    }
}

#[test]
fn unsuccessful_run_still_reports_explicit_zero_samples() {
    let mut failed = report(0, &[]);
    failed.stats.started = 2;
    failed.stats.errors = 2;
    failed.stats.timeouts = 2;
    let mut output = Vec::new();
    let error = write_report(&mut output, &[failed, report(0, &[])]).unwrap_err();
    assert!(error.to_string().contains("no HTTP responses completed"));
    let values = fields(&output);
    for key in [
        "worker_0_latency_samples",
        "worker_1_latency_samples",
        "latency_samples",
        "completed",
    ] {
        assert_eq!(values[key], "0");
    }
    assert_eq!(values["request_errors"], "2");
    assert_eq!(values["timeouts"], "2");
}

#[test]
fn report_propagates_output_failure() {
    struct Broken;
    impl std::io::Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let error = write_report(&mut Broken, &[report(1, &[10])]).unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::BrokenPipe
    );
}

#[test]
fn h2_partial_out_of_order_reset_and_expiration_report_exact_samples() {
    fn frame(kind: u8, flags: u8, id: u32, body: &[u8]) -> Vec<u8> {
        let mut bytes = (body.len() as u32).to_be_bytes()[1..].to_vec();
        bytes.extend([kind, flags]);
        bytes.extend(id.to_be_bytes());
        bytes.extend(body);
        bytes
    }
    let mut c = http2::Client::new();
    let mut r = report(0, &[]);
    let now = Instant::now();
    c.consume(c.output().len());
    for flags in [0, 1] {
        c.feed(
            &frame(4, flags, 0, &[]),
            now,
            &mut r.stats,
            &mut r.histogram,
        )
        .unwrap();
    }
    c.consume(c.output().len());
    c.start(
        &http2::hpack::encode_request("GET", "http", "localhost", "/", &[], 0),
        5,
        now,
        &mut r.stats,
    );
    c.consume(c.output().len());
    // Stream 1 waits for its body while 3 completes, 5 resets and 7 truncates.
    let mut bytes = frame(1, 4, 1, b"\x88\x0f\x0d\x013");
    bytes.extend(frame(1, 5, 3, &[0x8d])); // 404 is a completed response too.
    bytes.extend(frame(3, 0, 5, &7u32.to_be_bytes()));
    bytes.extend(frame(1, 5, 7, b"\x88\x0f\x0d\x013"));
    for byte in bytes {
        c.feed(
            &[byte],
            now + Duration::from_micros(10),
            &mut r.stats,
            &mut r.histogram,
        )
        .unwrap();
    }
    assert_eq!(
        (r.stats.completed, r.histogram.len(), r.stats.errors),
        (1, 1, 2)
    );
    let mut output = Vec::new();
    write_report(&mut output, std::slice::from_ref(&r)).unwrap();
    assert_eq!(fields(&output)["latency_samples"], "1");
    c.feed(
        &frame(0, 1, 1, b"abc"),
        now + Duration::from_micros(20),
        &mut r.stats,
        &mut r.histogram,
    )
    .unwrap();
    c.expire(
        now + Duration::from_secs(1),
        Duration::from_secs(1),
        &mut r.stats,
    );
    // The timed-out stream's late completion and repeated cleanup add no sample.
    c.feed(
        &frame(1, 5, 9, &[0x88]),
        now + Duration::from_secs(1),
        &mut r.stats,
        &mut r.histogram,
    )
    .unwrap();
    c.fail(&mut r.stats);
    assert_eq!(
        (
            r.stats.started,
            r.stats.completed,
            r.stats.errors,
            r.stats.timeouts
        ),
        (5, 2, 3, 1)
    );
    assert_eq!(r.histogram.len(), 2);
    assert_eq!(r.histogram.count_at(10), 1);
    assert_eq!(r.histogram.count_at(20), 1);
    output.clear();
    write_report(&mut output, &[r]).unwrap();
    let values = fields(&output);
    assert_eq!(values["worker_0_latency_samples"], "2");
    assert_eq!(values["latency_samples"], "2");
    assert_eq!(values["status_2xx"], "1");
    assert_eq!(values["status_4xx"], "1");
}

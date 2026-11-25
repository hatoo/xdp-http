#!/usr/bin/env python3
"""Create an evidence-only source copy; never instrument a production checkout.

Every ACK call is counted. Thread-local bounded counters avoid per-call output,
allocation and atomics. Instrumentation still perturbs scheduling: these counts
qualify workload exposure, never throughput. Refuse an unreviewed recovery body.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil

BASE_RECOVERY = 'd82228fe8360b6196de8a32dd113e4c26bd91bb15f22ef57f477977bec2ce19e'

RUST = r'''
use std::cell::RefCell;
struct Counts {
    flight: [u64; 257], cohort: [u64; 257],
    calls: u64, pushed: u64, pushed_only: u64, retired: u64, retired_only: u64,
    lost: u64, lost_only: u64, disposed: u64, disposed_only: u64,
    seen: u64, seen_only: u64, moves: u64, retained_moves: u64,
    max_flight: usize, max_cohort: usize, max_stored: usize, sparse: u64,
}
impl Counts {
    const fn new() -> Self { Self {
        flight: [0; 257], cohort: [0; 257], calls: 0, pushed: 0, pushed_only: 0,
        retired: 0, retired_only: 0, lost: 0, lost_only: 0, disposed: 0, disposed_only: 0,
        seen: 0, seen_only: 0, moves: 0, retained_moves: 0,
        max_flight: 0, max_cohort: 0, max_stored: 0, sparse: 0,
    } }
}
impl Drop for Counts {
    fn drop(&mut self) {
        if self.pushed == 0 { return; }
        let Self { flight, cohort, calls, pushed, pushed_only, retired, retired_only,
            lost, lost_only, disposed, disposed_only, seen, seen_only, moves, retained_moves,
            max_flight, max_cohort, max_stored, sparse } = self;
        eprintln!(r#"C448_ACK {{"stride":1,"flight_histogram_256_overflow":{flight:?},"cohort_histogram_256_overflow":{cohort:?},"calls":{calls},"pushed":{pushed},"pushed_ack_only":{pushed_only},"retired":{retired},"retired_ack_only":{retired_only},"lost":{lost},"lost_ack_only":{lost_only},"disposed":{disposed},"disposed_ack_only":{disposed_only},"seen":{seen},"seen_ack_only":{seen_only},"suffix_moves":{moves},"stable_retained_moves":{retained_moves},"max_flight":{max_flight},"max_cohort":{max_cohort},"max_stored":{max_stored},"sparse_calls":{sparse}}}"#);
    }
}
thread_local! { static COUNTS: RefCell<Counts> = const { RefCell::new(Counts::new()) }; }
pub fn push(stored: usize, only: bool) { COUNTS.with(|c| {
    let mut c = c.borrow_mut(); c.pushed += 1; c.pushed_only += u64::from(only);
    c.max_stored = c.max_stored.max(stored);
}); }
pub fn ack(flight: usize, only: usize, retired: usize, retired_only: usize,
           moves: usize, retained_moves: usize, ranges: usize) { COUNTS.with(|c| {
    let mut c = c.borrow_mut(); c.calls += 1;
    c.flight[flight.min(256)] += 1; c.cohort[retired.min(256)] += 1;
    c.max_flight = c.max_flight.max(flight); c.max_cohort = c.max_cohort.max(retired);
    c.seen += flight as u64; c.seen_only += only as u64;
    c.retired += retired as u64; c.retired_only += retired_only as u64;
    c.moves += moves as u64; c.retained_moves += retained_moves as u64;
    c.sparse += u64::from(ranges > 1);
}); }
pub fn lost(only: bool) { COUNTS.with(|c| {
    let mut c = c.borrow_mut(); c.lost += 1; c.lost_only += u64::from(only);
}); }
pub fn dispose(n: usize, only: usize) { COUNTS.with(|c| {
    let mut c = c.borrow_mut(); c.disposed += n as u64; c.disposed_only += only as u64;
}); }
'''


def replace_once(text, before, after):
    if text.count(before) != 1:
        raise ValueError('unreviewed source shape: ' + before)
    return text.replace(before, after, 1)


def create(source, destination):
    if hashlib.sha256((source / 'src/quic/recovery.rs').read_bytes()).hexdigest() != BASE_RECOVERY:
        raise ValueError('probe requires the reviewed baseline recovery implementation')
    destination.mkdir(parents=True, exist_ok=False)
    shutil.copytree(source / 'src', destination / 'src')
    for name in ('Cargo.toml', 'Cargo.lock'):
        shutil.copy2(source / name, destination / name)
    original = {str(p.relative_to(source)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in (source / 'src').rglob('*.rs')}
    main = destination / 'src/main.rs'
    main.write_text(main.read_text() + '\nmod ack_flight_probe;\n')
    (destination / 'src/ack_flight_probe.rs').write_text(RUST)
    recovery = destination / 'src/quic/recovery.rs'
    text = recovery.read_text()
    text = replace_once(text, '        self.packets.push(packet);',
        '        crate::ack_flight_probe::push(self.packets.len() + 1, !packet.ack_eliciting);\n        self.packets.push(packet);')
    start = text.index('    pub fn drain_acked(')
    end = text.index('\n    /// Packets that count as lost', start)
    method = text[start:end]
    method = replace_once(method, '        let mut i = 0;',
        '        let before = self.packets.len();\n        let start = acked.len();\n'
        '        let (mut only, mut retired_only, mut moves, mut retained_moves) = (0, 0, 0, 0);\n'
        '        let mut i = 0;')
    method = replace_once(method, '            let n = self.packets[i].number;',
        '            let n = self.packets[i].number;\n'
        '            only += usize::from(!self.packets[i].ack_eliciting);')
    method = replace_once(method, '                acked.push(self.packets.remove(i));',
        '                retired_only += usize::from(!self.packets[i].ack_eliciting);\n'
        '                moves += self.packets.len() - i - 1;\n'
        '                acked.push(self.packets.remove(i));')
    method = replace_once(method, '                i += 1;',
        '                retained_moves += usize::from(acked.len() > start);\n                i += 1;')
    method = replace_once(method, '        if let Some(max) = acked.iter()',
        '        crate::ack_flight_probe::ack(before, only, acked.len() - start, retired_only, moves, retained_moves, ranges.len());\n'
        '        if let Some(max) = acked.iter()')
    text = text[:start] + method + text[end:]
    text = replace_once(text, '                lost.push(self.packets.remove(i));',
        '                crate::ack_flight_probe::lost(!self.packets[i].ack_eliciting);\n                lost.push(self.packets.remove(i));')
    text += '\nimpl Drop for SentPackets { fn drop(&mut self) {\n'
    text += '    crate::ack_flight_probe::dispose(self.packets.len(), self.packets.iter().filter(|p| !p.ack_eliciting).count());\n} }\n'
    recovery.write_text(text)
    instrumented = {str(p.relative_to(destination)): hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in (destination / 'src').rglob('*.rs')}
    (destination / 'binding.json').write_text(json.dumps(dict(source=str(source),
        original=original, instrumented=instrumented, stride=1,
        warning='Diagnostic only; source instrumentation changes scheduling, never time this binary.'), indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('source', type=Path)
    parser.add_argument('destination', type=Path)
    args = parser.parse_args()
    create(args.source.resolve(strict=True), args.destination.resolve())

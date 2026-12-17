//! Measure burst throughput and scheduled delivery latency in separate passes.
use std::hint::spin_loop;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use fastqueue::{FastQueue, FastQueueConfig, ReadStatus};

const RECORDS: u32 = 100_000;
const TIMEOUT: Duration = Duration::from_secs(10);
const PERIOD: Duration = Duration::from_micros(10);

fn payload(sequence: u32) -> [u8; 56] {
    let mut bytes = [sequence as u8; 56];
    bytes[..4].copy_from_slice(&sequence.to_le_bytes());
    bytes
}

fn main() {
    let queue = FastQueue::create(FastQueueConfig::new(8 * 1024 * 1024)).unwrap();
    let mut reader = queue.consumer("observer");
    let (starts, rounds) = mpsc::channel::<Instant>();
    // Two untimed passes touch the entire ring. Drain each pass before the next.
    let periods = [Duration::ZERO, Duration::ZERO, Duration::ZERO, PERIOD];
    let writer = thread::spawn(move || {
        let mut writer = queue.producer().unwrap();
        let mut max_lateness = Duration::ZERO;
        for (round, period) in periods.into_iter().enumerate() {
            let start = rounds.recv_timeout(TIMEOUT).unwrap();
            while Instant::now() < start {
                spin_loop();
            }
            for i in 0..RECORDS {
                let bytes = payload(round as u32 * RECORDS + i);
                if !period.is_zero() {
                    let due = start + period * i;
                    while Instant::now() < due {
                        spin_loop();
                    }
                    max_lateness = max_lateness.max(due.elapsed());
                }
                writer.write(&bytes).unwrap();
            }
        }
        max_lateness
    });

    let mut latencies = vec![Duration::ZERO; RECORDS as usize];
    let mut burst = Duration::ZERO;
    let mut buf = [0; 56];
    for (round, period) in periods.into_iter().enumerate() {
        let start = Instant::now() + Duration::from_millis(1);
        starts.send(start).unwrap();
        for i in 0..RECORDS {
            let len = loop {
                match reader.try_read_status(&mut buf).unwrap() {
                    ReadStatus::Record { len } => break len,
                    ReadStatus::NoData => {
                        assert!(Instant::now() < start + TIMEOUT, "stalled at record {i}");
                        spin_loop();
                    }
                }
            };
            if !period.is_zero() {
                let due = start + period * i;
                latencies[i as usize] = Instant::now().checked_duration_since(due).unwrap();
            }
            assert_eq!(&buf[..len], &payload(round as u32 * RECORDS + i));
        }
        let elapsed = start.elapsed();
        assert!(elapsed < TIMEOUT, "round {round} timed out");
        if round == 2 {
            burst = elapsed;
        }
    }
    let late = writer.join().unwrap();
    latencies.sort_unstable();
    let percentile = |p: usize| latencies[(latencies.len() * p).div_ceil(1000) - 1];
    println!(
        "Burst: {RECORDS} records in {burst:?} ({:.0} records/s)",
        f64::from(RECORDS) / burst.as_secs_f64()
    );
    println!(
        "Scheduled every {PERIOD:?}: {RECORDS} samples, p50 {:?}, p99 {:?}, p99.9 {:?}, max {:?}",
        percentile(500),
        percentile(990),
        percentile(999),
        percentile(1000)
    );
    println!("Largest producer delay before write: {late:?}");
}

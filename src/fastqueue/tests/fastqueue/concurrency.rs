#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig};
use std::thread;

#[test]
fn multi_consumer_ordering_and_counter_monotonicity() {
    const N: u32 = 128;

    let queue = FastQueue::create(
        FastQueueConfig::new(32 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(256)
            .with_max_payload_bytes(256),
    )
    .expect("queue create");

    let q1 = queue.clone();
    let q2 = queue.clone();

    let c1 = thread::spawn(move || {
        let mut consumer = q1.consumer_with_cursor("c1", 0);
        let mut got = Vec::with_capacity(N as usize);
        let mut out = [0u8; 32];
        while got.len() < N as usize {
            let n = consumer.try_read(&mut out).expect("consumer1 read");
            if n == 0 {
                std::hint::spin_loop();
                continue;
            }
            let value = u32::from_le_bytes(out[..4].try_into().expect("bytes"));
            got.push(value);
        }
        got
    });

    let c2 = thread::spawn(move || {
        let mut consumer = q2.consumer_with_cursor("c2", 0);
        let mut got = Vec::with_capacity(N as usize);
        let mut out = [0u8; 32];
        while got.len() < N as usize {
            let n = consumer.try_read(&mut out).expect("consumer2 read");
            if n == 0 {
                std::hint::spin_loop();
                continue;
            }
            let value = u32::from_le_bytes(out[..4].try_into().expect("bytes"));
            got.push(value);
        }
        got
    });

    let mut producer = queue.producer().expect("producer");
    for i in 0..N {
        producer
            .write(&i.to_le_bytes())
            .expect("producer write sequence");
    }

    let got1 = c1.join().expect("join c1");
    let got2 = c2.join().expect("join c2");
    let expected: Vec<u32> = (0..N).collect();

    assert_eq!(got1, expected);
    assert_eq!(got2, expected);
}

#[test]
fn cached_non_counter_config_not_reloaded_from_header() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("cache", 0);

    queue.debug_write_header_u32_for_test(12, 1); // queue_bytes field
    queue.debug_write_header_u32_for_test(16, 1); // block_alignment field

    producer.write(b"still-works").expect("write");
    let mut out = [0u8; 32];
    let n = consumer.try_read(&mut out).expect("read");

    assert_eq!(&out[..n], b"still-works");
}

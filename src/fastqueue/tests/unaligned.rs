#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig};

#[test]
fn safe_len_access() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let payload = [1u8, 2, 3, 4, 5, 6, 7];
    producer.write(&payload).expect("write");

    let mut out = [0u8; 32];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(n, payload.len());
    assert_eq!(&out[..n], payload.as_slice());
}

#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig, ReadError};

#[test]
fn overflow_detection_enforced() {
    let queue = FastQueue::create(
        FastQueueConfig::new(1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(256),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("integration", 0);

    let payload = [0xABu8; 240];
    for _ in 0..8 {
        producer.write(&payload).expect("write");
    }

    let mut out = [0u8; 256];
    let err = consumer.try_read(&mut out).expect_err("overflow expected");
    assert!(matches!(
        err,
        ReadError::Overflow | ReadError::OverflowAfter
    ));
}

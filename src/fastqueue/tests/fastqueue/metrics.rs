#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig, ReadError};

#[test]
fn fastqueue_metrics_emitted() {
    let queue = FastQueue::create(
        FastQueueConfig::new(1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(256),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("reader", 0);

    let payload = [0xCDu8; 240];
    for _ in 0..8 {
        producer.write(&payload).expect("write");
    }

    let mut out = [0u8; 256];
    let err = consumer.try_read(&mut out).expect_err("overflow expected");
    assert!(matches!(
        err,
        ReadError::Overflow | ReadError::OverflowAfter
    ));

    let snap = consumer.metrics_snapshot();
    let prom = snap.to_prometheus();
    assert!(prom.contains("fastqueue_consumer_lag_bytes"));
    assert!(prom.contains("fastqueue_consumer_overwrite_lag_bytes"));
    assert!(prom.contains("fastqueue_overflow_total"));
    assert!(prom.contains("fastqueue_invalid_size_total"));
    assert!(prom.contains("consumer=\"reader\""));
}

#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig, ReadError};

#[test]
fn invalid_len_resync() {
    let queue = FastQueue::create(
        FastQueueConfig::new(2048)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    producer.write(&[0x55u8; 32]).expect("write");

    let mut consumer = queue.consumer_with_cursor("c", 0);

    // Corrupt payload_len at record start.
    queue.debug_write_header_u32_for_test(queue.header_bytes(), 9_999);

    let mut out = [0u8; 64];
    let err = consumer
        .try_read(&mut out)
        .expect_err("invalid size expected");
    assert_eq!(err, ReadError::InvalidSize);

    let metrics = consumer.metrics_snapshot();
    assert_eq!(metrics.fastqueue_invalid_size_total, 1);
}

#[test]
fn committed_fit_validation_resync() {
    let queue = FastQueue::create(
        FastQueueConfig::new(2048)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    producer.write(&[0x44u8; 64]).expect("write");

    // Force a committed snapshot that is smaller than stride.
    queue.debug_set_counters_for_test(8, 8);

    let mut consumer = queue.consumer_with_cursor("c", 0);
    let mut out = [0u8; 128];
    let err = consumer
        .try_read(&mut out)
        .expect_err("invalid size expected");
    assert_eq!(err, ReadError::InvalidSize);
}

#[test]
fn output_too_small_cursor_stability() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    producer.write(&[0x11u8; 32]).expect("write");

    let mut consumer = queue.consumer_with_cursor("c", 0);
    let before = consumer.local_cursor();

    let mut small = [0u8; 8];
    let err = consumer
        .try_read(&mut small)
        .expect_err("output-too-small expected");
    assert!(matches!(err, ReadError::OutputTooSmall { .. }));
    assert_eq!(consumer.local_cursor(), before);
    assert_eq!(consumer.metrics_snapshot().fastqueue_overflow_total, 0);
    assert_eq!(consumer.metrics_snapshot().fastqueue_invalid_size_total, 0);

    let mut big = [0u8; 64];
    let n = consumer.try_read(&mut big).expect("read after resize");
    assert_eq!(n, 32);
}

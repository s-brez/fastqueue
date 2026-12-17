use fastqueue::{FastQueue, FastQueueConfig, FastQueueError};

#[test]
fn cached_write_counter() {
    let queue = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(256)
            .with_max_payload_bytes(1024),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    for _ in 0..4 {
        producer.write(b"abc").expect("write");
    }

    assert!(producer.write_counter_snapshot() >= producer.local_cursor());
    assert_eq!(producer.write_counter_snapshot() % 256, 0);
}

#[test]
fn write_counter_block_constraints_enforced() {
    let err = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(300)
            .with_max_payload_bytes(512),
    )
    .err()
    .expect("write block must be power-of-two and aligned");
    assert!(matches!(err, FastQueueError::InvalidWriteBlockBytes(300)));

    let err2 = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(16 * 1024)
            .with_max_payload_bytes(512),
    )
    .err()
    .expect("write block > queue must fail");
    assert!(matches!(err2, FastQueueError::InvalidWriteBlockBytes(v) if v == 16 * 1024));
}

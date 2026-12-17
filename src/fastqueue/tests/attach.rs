#![allow(deprecated)]

use fastqueue::{AttachOptions, FastQueue, FastQueueConfig, FastQueueError};

#[test]
fn tail_attach_default() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    producer.write(b"historical").expect("write");

    let mut consumer = queue.consumer("tail");
    let mut out = [0u8; 64];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(n, 0);
}

#[test]
fn explicit_cursor_validation_resync() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    producer.write(b"one").expect("write");

    let mut valid = queue.consumer_with_cursor("valid", 0);
    assert!(!valid.was_resynced_on_attach());

    let mut out = [0u8; 16];
    let n = valid.try_read(&mut out).expect("read");
    assert_eq!(&out[..n], b"one");

    let (tail, _) = queue.counters();
    let invalid_cursor = tail.saturating_add(queue.queue_bytes() as u64 + 1);
    let invalid = queue.consumer_with_cursor("invalid", invalid_cursor);
    assert!(invalid.was_resynced_on_attach());

    let unaligned = queue.consumer_with_cursor("unaligned", 1);
    assert!(unaligned.was_resynced_on_attach());
}

#[test]
fn attach_counter_snapshot_sanity_best_effort_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    queue.debug_set_counters_for_test(10, 1);
    let handle = queue.export_handle().expect("export handle");
    let _attached = FastQueue::attach(handle, AttachOptions::default())
        .expect("attach snapshot validation is best effort");
}

#[test]
fn same_process_attach_single_producer_enforced() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let producer = queue.producer().expect("producer");
    let handle = queue.export_handle().expect("export handle");
    let attached = FastQueue::attach(handle, AttachOptions::default()).expect("attach");
    assert_eq!(queue.queue_instance_id(), attached.queue_instance_id());

    let err = match attached.producer() {
        Ok(_) => panic!("producer lease must reject same-process second producer"),
        Err(err) => err,
    };
    assert!(matches!(err, FastQueueError::ProducerAlreadyAttached));

    drop(producer);
    let _producer_after_release = attached.producer().expect("producer after release");
}

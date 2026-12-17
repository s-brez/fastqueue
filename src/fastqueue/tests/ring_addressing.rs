#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig};

#[test]
fn offset_rules_enforced() {
    let queue = FastQueue::create(
        FastQueueConfig::new(12 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(2048),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    for idx in 0..32u8 {
        let payload = [idx; 15];
        producer.write(&payload).expect("write");
    }

    let mut out = [0u8; 64];
    for idx in 0..32u8 {
        let n = consumer.try_read(&mut out).expect("read");
        assert_eq!(n, 15);
        assert_eq!(&out[..n], &[idx; 15]);
    }
}

#[test]
fn single_map_split_copy_required() {
    let queue = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(7000),
    )
    .expect("queue create");
    assert!(!queue.is_double_mapped());

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let first = vec![0x11u8; 6000];
    let second = vec![0x22u8; 2500];

    producer.write(&first).expect("write first");

    let mut out_a = vec![0u8; 7000];
    let n1 = consumer.try_read(&mut out_a).expect("read first");
    assert_eq!(&out_a[..n1], first.as_slice());

    // Advance consumer before second write so wrap can be tested without overflow.
    producer.write(&second).expect("write second");
    let mut out_b = vec![0u8; 7000];
    let n2 = consumer.try_read(&mut out_b).expect("read second");
    assert_eq!(&out_b[..n2], second.as_slice());
}

#[test]
fn single_map_split_copy_supports_vectored_payload() {
    let queue = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(7000),
    )
    .expect("queue create");
    assert!(!queue.is_double_mapped());

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let first = vec![0x11u8; 6000];
    let second_a = vec![0x22u8; 997];
    let second_b = vec![0x33u8; 1001];
    let second_c = vec![0x44u8; 502];

    producer.write(&first).expect("write first");

    let mut out_a = vec![0u8; 7000];
    let n1 = consumer.try_read(&mut out_a).expect("read first");
    assert_eq!(&out_a[..n1], first.as_slice());

    producer
        .write_vectored(&[
            second_a.as_slice(),
            second_b.as_slice(),
            second_c.as_slice(),
        ])
        .expect("write vectored second");

    let mut expected = Vec::with_capacity(second_a.len() + second_b.len() + second_c.len());
    expected.extend_from_slice(&second_a);
    expected.extend_from_slice(&second_b);
    expected.extend_from_slice(&second_c);

    let mut out_b = vec![0u8; 7000];
    let n2 = consumer.try_read(&mut out_b).expect("read second");
    assert_eq!(&out_b[..n2], expected.as_slice());
}

#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig, ReadStatus};

#[test]
fn overwrite_safe_enforced() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(1024),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let payload = [1u8, 2, 3, 4, 5];
    producer.write(&payload).expect("write");

    let mut out = [0u8; 32];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(&out[..n], payload.as_slice());
}

#[test]
fn overwrite_safe_copy_preserves_small_frame_lengths_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(192),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);
    let mut out = vec![0u8; 192];

    for len in 0usize..=160 {
        let payload = (0..len)
            .map(|idx| (idx as u8).wrapping_mul(17).wrapping_add(len as u8))
            .collect::<Vec<_>>();
        producer.write(&payload).expect("write");
        match consumer.try_read_status(&mut out).expect("read") {
            ReadStatus::Record { len: observed_len } => {
                assert_eq!(observed_len, payload.len());
                assert_eq!(&out[..observed_len], payload.as_slice());
            }
            ReadStatus::NoData => panic!("record should be available"),
        }
    }
}

#[test]
fn backend_compile_time_enforced() {
    const {
        assert!(cfg!(feature = "overwrite_permitted") ^ cfg!(feature = "no_overwrite"));
        assert!(cfg!(feature = "overwrite_permitted"));
    }
}

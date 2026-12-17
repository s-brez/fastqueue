#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig, ReadError};
use proptest::prelude::*;

proptest! {
    #[test]
    #[ignore]
    fn single_map_wrap_split_copy(second in proptest::collection::vec(any::<u8>(), 2200..3000usize)) {
        let queue = FastQueue::create(
            FastQueueConfig::new(8 * 1024)
                .with_block_alignment(8)
                .with_write_block_bytes(0)
                .with_max_payload_bytes(7000),
        ).expect("queue create");

        let mut producer = queue.producer().expect("producer");
        let mut consumer = queue.consumer_with_cursor("prop", 0);

        let first = vec![0xAAu8; 6000];
        producer.write(&first).expect("write first");

        let mut out_a = vec![0u8; 7000];
        let n1 = consumer.try_read(&mut out_a).expect("read first");
        prop_assert_eq!(&out_a[..n1], first.as_slice());

        producer.write(&second).expect("write second");
        let mut out_b = vec![0u8; 7000];
        let n2 = consumer.try_read(&mut out_b).expect("read second");
        prop_assert_eq!(&out_b[..n2], second.as_slice());
    }

    #[test]
    #[ignore]
    fn committed_fit_rejected_before_copy(payload in proptest::collection::vec(any::<u8>(), 1..256usize)) {
        let queue = FastQueue::create(
            FastQueueConfig::new(4 * 1024)
                .with_block_alignment(8)
                .with_write_block_bytes(0)
                .with_max_payload_bytes(1024),
        ).expect("queue create");

        let mut producer = queue.producer().expect("producer");
        producer.write(&payload).expect("write");

        queue.debug_set_counters_for_test(1, 1);

        let mut consumer = queue.consumer_with_cursor("prop", 0);
        let mut out = vec![0u8; 1024];
        let err = consumer.try_read(&mut out).expect_err("invalid size expected");
        prop_assert_eq!(err, ReadError::InvalidSize);
    }

    #[test]
    #[ignore]
    fn payload_len_overflow_guard_resync(corrupt_len in (u32::MAX - 1024)..=u32::MAX) {
        let queue = FastQueue::create(
            FastQueueConfig::new(4 * 1024)
                .with_block_alignment(8)
                .with_write_block_bytes(0)
                .with_max_payload_bytes(1024),
        ).expect("queue create");

        let mut producer = queue.producer().expect("producer");
        producer.write(b"seed").expect("write");

        queue.debug_write_header_u32_for_test(queue.header_bytes(), corrupt_len);

        let mut consumer = queue.consumer_with_cursor("prop", 0);
        let mut out = [0u8; 128];
        let err = consumer.try_read(&mut out).expect_err("invalid size expected");
        prop_assert_eq!(err, ReadError::InvalidSize);
    }
}

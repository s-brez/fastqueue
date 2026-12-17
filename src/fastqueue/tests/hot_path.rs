#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig};

#[test]
fn consumer_endpoint_is_cache_line_aligned() {
    assert_eq!(std::mem::align_of::<fastqueue::Consumer>(), 64);
}

#[test]
fn non_counter_config_cached_local_state() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    assert!(producer.cached_config_matches_layout());
    assert!(consumer.cached_config_matches_layout());

    // Mutate non-counter header fields after attach.
    queue.debug_write_header_u32_for_test(12, 1234); // queue_bytes field in header prefix
    queue.debug_write_header_u32_for_test(16, 32); // block_alignment field in header prefix

    producer.write(b"cache-proof").expect("write");
    let mut out = [0u8; 32];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(&out[..n], b"cache-proof");

    assert!(producer.cached_config_matches_layout());
    assert!(consumer.cached_config_matches_layout());
}

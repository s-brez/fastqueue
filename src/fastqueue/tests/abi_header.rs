mod common;

use fastqueue::{FastQueue, FASTQUEUE_MAGIC_FQ00, HEADER_BYTES};

#[test]
fn header_layout_valid() {
    let queue = FastQueue::create(common::base_config(8 * 1024)).expect("queue create");

    assert_eq!(HEADER_BYTES, 4);
    assert_eq!(FASTQUEUE_MAGIC_FQ00, 0x3030_5146);
    assert!(queue.header_bytes() >= 192);
    assert_eq!(queue.header_bytes() % 64, 0);
    assert_eq!(queue.header_bytes() % queue.block_alignment(), 0);
    assert!(queue.mapping_len() >= queue.header_bytes() + queue.queue_bytes());
}

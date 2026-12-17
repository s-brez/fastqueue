mod common;

use fastqueue::{record_stride_bytes, FastQueue, FastQueueConfig, FastQueueError, HEADER_BYTES};

#[test]
fn stride_alignment_enforced() {
    for payload_len in [0usize, 1, 3, 4, 7, 8, 15, 16, 31] {
        let stride = record_stride_bytes(payload_len, 8).expect("stride");
        assert_eq!(stride % 8, 0);
        assert!(stride >= HEADER_BYTES + payload_len);
    }
}

#[test]
fn block_alignment_constraints_enforced() {
    let err = FastQueue::create(FastQueueConfig::new(4096).with_block_alignment(4))
        .err()
        .expect("invalid block alignment must fail");
    assert!(matches!(err, FastQueueError::InvalidBlockAlignment(4)));

    let ok = FastQueue::create(common::base_config(4096)).expect("valid config");
    assert_eq!(ok.block_alignment(), 8);
}

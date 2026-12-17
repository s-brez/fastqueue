mod common;

use fastqueue::FastQueue;

#[test]
fn participants_rw_mapping_required() {
    let queue = FastQueue::create(common::base_config(8 * 1024)).expect("queue create");
    assert!(queue.participant_mapping_is_rw());
}

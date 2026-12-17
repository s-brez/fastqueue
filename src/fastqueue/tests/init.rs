mod common;

use fastqueue::FastQueue;

#[test]
fn counters_initialized_equal() {
    let queue = FastQueue::create(common::base_config(8 * 1024)).expect("queue create");
    let (read, write) = queue.counters();
    assert_eq!(read, write);
}

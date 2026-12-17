mod common;

use fastqueue::FastQueue;

#[test]
fn counter_ordering_contract() {
    let queue = FastQueue::create(common::base_config(16 * 1024)).expect("queue create");
    let mut producer = queue.producer().expect("producer");

    let mut last_read = 0u64;
    let mut last_write = 0u64;

    for _ in 0..8 {
        producer.write(b"abcd").expect("write");
        let (read, write) = queue.counters();

        assert!(read >= last_read);
        assert!(write >= last_write);
        assert!(write >= read);

        last_read = read;
        last_write = write;
    }
}

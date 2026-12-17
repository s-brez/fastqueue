#![allow(deprecated)]

mod common;

use fastqueue::{FastQueue, FastQueueError};

#[test]
fn spmc_single_producer() {
    let queue = FastQueue::create(common::base_config(16 * 1024)).expect("queue create");

    let mut consumer_a = queue.consumer_with_cursor("a", 0);
    let mut consumer_b = queue.consumer_with_cursor("b", 0);

    let mut producer = queue.producer().expect("producer attach");
    let err = queue.producer().err().expect("second producer must fail");
    assert!(matches!(err, FastQueueError::ProducerAlreadyAttached));

    producer.write(b"one").expect("write1");
    producer.write(b"two").expect("write2");

    let mut out_a = [0u8; 16];
    let mut out_b = [0u8; 16];

    let n1a = consumer_a.try_read(&mut out_a).expect("read a1");
    let n1b = consumer_b.try_read(&mut out_b).expect("read b1");
    assert_eq!(&out_a[..n1a], b"one");
    assert_eq!(&out_b[..n1b], b"one");

    let n2a = consumer_a.try_read(&mut out_a).expect("read a2");
    let n2b = consumer_b.try_read(&mut out_b).expect("read b2");
    assert_eq!(&out_a[..n2a], b"two");
    assert_eq!(&out_b[..n2b], b"two");
}

#[test]
fn producer_reacquire_after_drop_allowed() {
    let queue = FastQueue::create(common::base_config(16 * 1024)).expect("queue create");

    let mut producer = queue.producer().expect("producer attach");
    producer.write(b"one").expect("write1");
    drop(producer);

    let mut producer2 = queue.producer().expect("producer reattach");
    producer2.write(b"two").expect("write2");
}

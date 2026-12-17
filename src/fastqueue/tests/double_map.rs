#![allow(deprecated)]

use fastqueue::{FastQueue, FastQueueConfig};

#[test]
fn double_map_invariants() {
    let queue = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(7000)
            .with_double_mapping(true),
    )
    .expect("queue create");

    if !queue.is_double_mapped() {
        return;
    }

    #[cfg(unix)]
    {
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize };
        assert_eq!(queue.header_bytes() % page, 0);
        assert_eq!(queue.queue_bytes() % page, 0);
    }

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let first = vec![0x33u8; 6000];
    let second = vec![0x44u8; 2500];
    producer.write(&first).expect("write first");

    let mut out = vec![0u8; 7000];
    let n1 = consumer.try_read(&mut out).expect("read first");
    assert_eq!(&out[..n1], first.as_slice());

    // Advance consumer before second write so wrap can be tested without overflow.
    producer.write(&second).expect("write second");
    let n2 = consumer.try_read(&mut out).expect("read second");
    assert_eq!(&out[..n2], second.as_slice());
}

#[test]
fn double_map_vectored_wrap_reads_contiguous_payload_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(7000)
            .with_double_mapping(true),
    )
    .expect("queue create");

    if !queue.is_double_mapped() {
        return;
    }

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let first = vec![0x11u8; 6000];
    producer.write(&first).expect("write first");

    let mut out = vec![0u8; 7000];
    let n1 = consumer.try_read(&mut out).expect("read first");
    assert_eq!(&out[..n1], first.as_slice());

    let p0 = vec![0x22u8; 700];
    let p1 = vec![0x33u8; 1300];
    let p2 = vec![0x44u8; 500];
    producer
        .write_vectored(&[p0.as_slice(), p1.as_slice(), p2.as_slice()])
        .expect("write vectored wrap");

    let n2 = consumer.try_read(&mut out).expect("read vectored wrap");
    let expected = [p0.as_slice(), p1.as_slice(), p2.as_slice()].concat();
    assert_eq!(&out[..n2], expected.as_slice());
}

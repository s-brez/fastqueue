#![cfg(feature = "no_overwrite")]

use fastqueue::{FastQueue, FastQueueConfig, ReadStatus};

#[test]
fn reserve_flush_roundtrip() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let reservation = unsafe { producer.reserve(5) }.expect("reserve");
    let (first, second) = unsafe { producer.payload_segments_mut(&reservation) };
    first.copy_from_slice(b"hello");
    assert!(second.is_none());
    unsafe { producer.flush(reservation) };

    let mut out = [0u8; 16];
    let status = unsafe { consumer.try_read_status(&mut out) }.expect("read status");
    assert_eq!(status, ReadStatus::Record { len: 5 });
    assert_eq!(&out[..5], b"hello");
}

#[test]
fn reserve_flush_wrap_segments() {
    let queue = FastQueue::create(
        FastQueueConfig::new(8 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(7000),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    let first_payload = vec![0x11u8; 6000];
    unsafe { producer.write(&first_payload) }.expect("write first");

    let mut out = vec![0u8; 7000];
    let first_status = unsafe { consumer.try_read_status(&mut out) }.expect("read first");
    assert_eq!(
        first_status,
        ReadStatus::Record {
            len: first_payload.len()
        }
    );
    assert_eq!(&out[..first_payload.len()], first_payload.as_slice());

    let second_payload = vec![0x22u8; 2500];
    let reservation = unsafe { producer.reserve(second_payload.len()) }.expect("reserve second");
    let (first, second) = unsafe { producer.payload_segments_mut(&reservation) };
    assert!(second.is_some());

    let first_len = first.len();
    first.copy_from_slice(&second_payload[..first_len]);
    let second = second.expect("wrapped segment");
    second.copy_from_slice(&second_payload[first_len..]);
    unsafe { producer.flush(reservation) };

    let second_status = unsafe { consumer.try_read_status(&mut out) }.expect("read second");
    assert_eq!(
        second_status,
        ReadStatus::Record {
            len: second_payload.len()
        }
    );
    assert_eq!(&out[..second_payload.len()], second_payload.as_slice());
}

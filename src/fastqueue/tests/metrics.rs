#![allow(deprecated)]

use fastqueue::ConsumerMetricsSnapshot;
use fastqueue::{FastQueue, FastQueueConfig, ReadError};

#[test]
fn fastqueue_metrics_emitted() {
    let queue = FastQueue::create(
        FastQueueConfig::new(1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(256),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("metrics", 0);

    producer.write(&[0xAA; 240]).expect("write1");
    producer.write(&[0xBB; 240]).expect("write2");
    producer.write(&[0xCC; 240]).expect("write3");
    producer.write(&[0xDD; 240]).expect("write4");
    producer.write(&[0xEE; 240]).expect("write5");

    let mut out = [0u8; 256];
    let err = consumer.try_read(&mut out).expect_err("overflow expected");
    assert!(matches!(
        err,
        ReadError::Overflow | ReadError::OverflowAfter
    ));

    let metrics = consumer.metrics_snapshot();
    let (lag, overwrite_lag) = consumer.lag_bytes_snapshot();
    let prom = metrics.to_prometheus();

    assert!(prom.contains("fastqueue_consumer_lag_bytes"));
    assert!(prom.contains("fastqueue_consumer_overwrite_lag_bytes"));
    assert!(prom.contains("fastqueue_overflow_total"));
    assert!(prom.contains("fastqueue_invalid_size_total"));
    assert!(prom.contains("consumer=\"metrics\""));
    assert_eq!(lag, metrics.fastqueue_consumer_lag_bytes);
    assert_eq!(
        overwrite_lag,
        metrics.fastqueue_consumer_overwrite_lag_bytes
    );
}

#[test]
fn fastqueue_metrics_escape_prometheus_labels_expected() {
    let metrics = ConsumerMetricsSnapshot {
        consumer: "reader\\node\"a\nraw".to_owned(),
        fastqueue_consumer_lag_bytes: 1,
        fastqueue_consumer_overwrite_lag_bytes: 2,
        fastqueue_overflow_total: 3,
        fastqueue_invalid_size_total: 4,
    };

    let prom = metrics.to_prometheus();
    assert!(prom.contains(r#"consumer="reader\\node\"a\nraw""#));
    assert!(!prom.contains("consumer=\"reader\\node\"a\nraw\""));
}

#![allow(deprecated)]

use fastqueue::{
    FastQueue, FastQueueConfig, PayloadCopyBatchAction, PayloadCopyBatchHandler,
    PayloadCopyBatchPostCopy, PayloadCopyBatchTerminal, PayloadCopyError, PeekCopyStatus,
    PeekStatus, ReadError, ReadStatus, SharedProducer,
};

#[test]
fn safe_api_boundary() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    producer.write(b"abc").expect("write");
    let mut out = [0u8; 8];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(&out[..n], b"abc");
}

#[test]
fn borrowed_slice_overwrite_forbidden() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    producer.write(b"owned").expect("write");
    let owned = consumer
        .try_read_owned(32)
        .expect("try_read_owned")
        .expect("data");
    assert_eq!(owned, b"owned");
}

#[test]
fn vectored_write_preserves_logical_payload() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("c", 0);

    producer
        .write_vectored(&[b"a", b"bc", b"", b"defg"])
        .expect("vectored write");

    let mut out = [0u8; 16];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(&out[..n], b"abcdefg");
}

#[test]
fn shared_producer_writes_vectored_payload() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let producer = SharedProducer::new(queue.producer().expect("producer"));
    let mut consumer = queue.consumer_with_cursor("c", 0);

    producer
        .write_vectored(&[b"ab", b"cde", b"f"])
        .expect("shared vectored write");

    let mut out = [0u8; 16];
    let n = consumer.try_read(&mut out).expect("read");
    assert_eq!(&out[..n], b"abcdef");
}

#[test]
fn zero_len_record_status_and_owned_semantics() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("zero", 0);

    producer.write(&[]).expect("write zero-len");

    let mut out = [0u8; 8];
    let status = consumer.try_read_status(&mut out).expect("read status");
    assert_eq!(status, ReadStatus::Record { len: 0 });

    let status2 = consumer
        .try_read_status(&mut out)
        .expect("read status no data");
    assert_eq!(status2, ReadStatus::NoData);

    producer.write(&[]).expect("write zero-len 2");
    let owned = consumer.try_read_owned(8).expect("owned read");
    assert_eq!(owned, Some(Vec::new()));
}

#[test]
fn skip_status_advances_without_payload_copy() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("skip", 0);

    producer.write(b"skip-me").expect("write first");
    producer.write(b"read-me").expect("write second");

    let first_cursor = consumer.cursor_snapshot();
    let skipped = consumer.try_skip_status().expect("skip status");
    assert_eq!(skipped, ReadStatus::Record { len: 7 });
    assert!(consumer.cursor_snapshot() > first_cursor);

    let mut out = [0u8; 16];
    let read = consumer.try_read_status(&mut out).expect("read after skip");
    assert_eq!(read, ReadStatus::Record { len: 7 });
    assert_eq!(&out[..7], b"read-me");

    let empty = consumer.try_skip_status().expect("skip empty");
    assert_eq!(empty, ReadStatus::NoData);
}

#[test]
fn payload_prefix_peek_does_not_advance_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("peek", 0);

    producer.write(b"abcdef").expect("write");
    let start_cursor = consumer.cursor_snapshot();
    let mut prefix = [0u8; 3];
    let peek = consumer
        .try_peek_payload_prefix(&mut prefix)
        .expect("peek prefix");
    assert_eq!(
        peek,
        PeekStatus::Record {
            len: 6,
            copied: 3,
            end_cursor: 16
        }
    );
    assert_eq!(&prefix, b"abc");
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let mut out = [0u8; 8];
    let read = consumer.try_read_status(&mut out).expect("read");
    assert_eq!(read, ReadStatus::Record { len: 6 });
    assert_eq!(&out[..6], b"abcdef");
}

#[test]
fn payload_copier_copies_selected_range_and_advances_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("selected-copy", 0);

    producer.write(b"header-body-preview").expect("write");
    let mut body = [0u8; 4];
    let status = consumer
        .try_read_status_with_payload_copier(|len, copier| {
            assert_eq!(len, 19);
            copier.copy_range_to(7, &mut body)
        })
        .expect("selected copy");
    assert_eq!(status, ReadStatus::Record { len: 19 });
    assert_eq!(&body, b"body");

    let empty = consumer
        .try_peek_payload_prefix(&mut body)
        .expect("peek empty");
    assert_eq!(empty, PeekStatus::NoData);
}

#[test]
fn payload_copier_observes_selected_range_without_reread_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("selected-copy-observe", 0);

    producer.write(b"header-body-preview").expect("write");
    let mut body = [0u8; 4];
    let mut observed = Vec::new();
    let status = consumer
        .try_read_status_with_payload_copier(|len, copier| {
            assert_eq!(len, 19);
            copier.copy_range_to_observing(7, &mut body, |chunk| {
                observed.extend_from_slice(chunk);
                Ok(())
            })
        })
        .expect("selected observing copy");
    assert_eq!(status, ReadStatus::Record { len: 19 });
    assert_eq!(&body, b"body");
    assert_eq!(observed, b"body");
}

#[test]
#[allow(unsafe_code)]
fn payload_copier_aligned_observing_prevalidated_reports_exact_destination_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("selected-copy-aligned-observe-once", 0);

    producer.write(b"abcdefghIJKLmnop").expect("write");
    let mut body = [0u8; 4];
    let mut observed = Vec::new();
    let mut calls = 0usize;
    let status = consumer
        .try_read_status_with_payload_copier(|len, copier| {
            assert_eq!(len, 16);
            // SAFETY: offset 8 is 4-byte aligned and the 4-byte destination
            // lies entirely within the current FastQueue record.
            unsafe {
                copier.copy_aligned_range_to_observing_prevalidated(8, &mut body, |chunk| {
                    calls += 1;
                    observed.extend_from_slice(chunk);
                    Ok(())
                })
            }
        })
        .expect("selected aligned observing copy");
    assert_eq!(status, ReadStatus::Record { len: 16 });
    assert_eq!(&body, b"IJKL");
    assert_eq!(observed, b"IJKL");
    assert_eq!(calls, 1);
}

#[test]
#[allow(unsafe_code)]
fn payload_copier_aligned_crc32c_prevalidated_folds_exact_destination_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("selected-copy-aligned-crc", 0);

    producer.write(b"abcdefghIJKLmnop").expect("write");
    let mut body = [0u8; 8];
    let mut folded = None;
    let status = consumer
        .try_read_status_with_payload_copier(|len, copier| {
            assert_eq!(len, 16);
            // SAFETY: offset 4 is 4-byte aligned and the 8-byte destination
            // lies entirely within the current FastQueue record.
            let crc = unsafe {
                copier.copy_aligned_range_to_crc32c_prevalidated(4, &mut body, 0, |crc, bytes| {
                    bytes
                        .iter()
                        .fold(crc, |acc, byte| acc.wrapping_add(u32::from(*byte)))
                })
            }?;
            folded = Some(crc);
            Ok(())
        })
        .expect("selected aligned crc copy");
    assert_eq!(status, ReadStatus::Record { len: 16 });
    assert_eq!(&body, b"efghIJKL");
    let expected = body
        .iter()
        .fold(0u32, |acc, byte| acc.wrapping_add(u32::from(*byte)));
    assert_eq!(folded, Some(expected));
}

#[test]
fn payload_copier_commit_token_defers_cursor_advance_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("selected-copy-commit", 0);

    producer.write(b"header-body-preview").expect("write");
    let start_cursor = consumer.cursor_snapshot();
    let mut body = [0u8; 4];
    let commit = consumer
        .try_copy_payload_with_copier(|len, copier| {
            assert_eq!(len, 19);
            copier.copy_range_to(7, &mut body)
        })
        .expect("selected copy")
        .expect("copy commit token");
    assert_eq!(&body, b"body");
    assert_eq!(commit.len(), 19);
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let committed_len = consumer.commit_payload_copy(commit);
    assert_eq!(committed_len, 19);
    assert_ne!(consumer.cursor_snapshot(), start_cursor);

    let empty = consumer
        .try_peek_payload_prefix(&mut body)
        .expect("peek empty");
    assert_eq!(empty, PeekStatus::NoData);
}

#[test]
fn payload_prefix_copy_token_reuses_peeked_record_and_defers_advance_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("prefix-copy-commit", 0);

    producer.write(b"route:durable-body").expect("write");
    let start_cursor = consumer.cursor_snapshot();
    let mut prefix = [0u8; 6];
    let peek = consumer
        .try_peek_payload_prefix_for_copy(&mut prefix)
        .expect("peek prefix for copy");
    let PeekCopyStatus::Record {
        len,
        copied,
        end_cursor,
        copy_token,
    } = peek
    else {
        panic!("expected record");
    };
    assert_eq!(len, 18);
    assert_eq!(copied, 6);
    assert_eq!(end_cursor, 24);
    assert_eq!(&prefix, b"route:");
    assert_eq!(copy_token.len(), 18);
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let mut body = [0u8; 12];
    let commit = consumer
        .try_copy_peeked_payload_with_copier(copy_token, |observed_len, copier| {
            assert_eq!(observed_len, 18);
            copier.copy_range_to(6, &mut body)
        })
        .expect("copy peeked payload");
    assert_eq!(&body, b"durable-body");
    assert_eq!(commit.len(), 18);
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let committed_len = consumer.commit_payload_copy(commit);
    assert_eq!(committed_len, 18);
    assert_ne!(consumer.cursor_snapshot(), start_cursor);
}

#[test]
fn payload_prefix_copy_token_rejects_stale_cursor_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("prefix-copy-stale", 0);

    producer.write(b"first").expect("write first");
    producer.write(b"second").expect("write second");

    let mut prefix = [0u8; 3];
    let PeekCopyStatus::Record { copy_token, .. } = consumer
        .try_peek_payload_prefix_for_copy(&mut prefix)
        .expect("peek prefix for copy")
    else {
        panic!("expected record");
    };

    let skipped = consumer.try_skip_status().expect("skip first");
    assert_eq!(skipped, ReadStatus::Record { len: 5 });
    let mut out = [0u8; 6];
    let err = consumer
        .try_copy_peeked_payload_with_copier(copy_token, |_, copier| {
            copier.copy_range_to(0, &mut out)
        })
        .expect_err("stale token should be rejected");
    assert_eq!(err, ReadError::InvalidSize);

    let read = consumer.try_read_status(&mut out).expect("read second");
    assert_eq!(read, ReadStatus::Record { len: 6 });
    assert_eq!(&out, b"second");
}

#[test]
fn payload_prefix_copy_fallible_callback_error_preserves_cursor_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("prefix-copy-fallible-error", 0);

    producer.write(b"still-readable").expect("write");
    let start_cursor = consumer.cursor_snapshot();
    let mut prefix = [0u8; 5];
    let PeekCopyStatus::Record { copy_token, .. } = consumer
        .try_peek_payload_prefix_for_copy(&mut prefix)
        .expect("peek prefix for copy")
    else {
        panic!("expected record");
    };

    let err = consumer
        .try_copy_peeked_payload_with_copier_fallible(copy_token, |_, _| {
            Err("downstream-stage-rejected")
        })
        .expect_err("callback error");
    assert!(matches!(
        err,
        PayloadCopyError::Callback("downstream-stage-rejected")
    ));
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let mut out = [0u8; 16];
    let read = consumer.try_read_status(&mut out).expect("read");
    assert_eq!(read, ReadStatus::Record { len: 14 });
    assert_eq!(&out[..14], b"still-readable");
}

#[test]
fn payload_current_copy_fallible_after_prefix_peek_preserves_cursor_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("current-copy-fallible", 0);

    producer.write(b"route:durable-body").expect("write");
    let start_cursor = consumer.cursor_snapshot();
    let mut prefix = [0u8; 6];
    let peek = consumer
        .try_peek_payload_prefix(&mut prefix)
        .expect("peek prefix");
    assert_eq!(
        peek,
        PeekStatus::Record {
            len: 18,
            copied: 6,
            end_cursor: 24
        }
    );
    assert_eq!(&prefix, b"route:");

    let mut body = [0u8; 12];
    let commit = consumer
        .try_copy_payload_with_copier_fallible(|observed_len, copier| {
            assert_eq!(observed_len, 18);
            copier
                .copy_range_to(6, &mut body)
                .map_err(|_| "copy failed")
        })
        .expect("copy current payload")
        .expect("copy commit token");
    assert_eq!(&body, b"durable-body");
    assert_eq!(commit.len(), 18);
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let committed_len = consumer.commit_payload_copy(commit);
    assert_eq!(committed_len, 18);
    assert_ne!(consumer.cursor_snapshot(), start_cursor);
}

#[test]
fn payload_prefix_batch_copy_commits_only_accepted_prefix_expected() {
    struct StopAfterTwo<'a> {
        accepted: &'a mut Vec<Vec<u8>>,
    }

    impl PayloadCopyBatchHandler for StopAfterTwo<'_> {
        type Copied = Vec<u8>;
        type Terminal = &'static str;
        type Error = &'static str;

        fn copy_payload(
            &mut self,
            prefix: fastqueue::PayloadPrefix<'_>,
            copier: fastqueue::PayloadCopier<'_>,
        ) -> Result<PayloadCopyBatchAction<Self::Copied, Self::Terminal>, Self::Error> {
            let mut out = vec![0u8; prefix.len()];
            copier.copy_to(&mut out).map_err(|_| "copy failed")?;
            Ok(PayloadCopyBatchAction::Copied(out))
        }

        fn accept_copied(
            &mut self,
            copied: Self::Copied,
        ) -> Result<PayloadCopyBatchPostCopy<Self::Terminal>, Self::Error> {
            self.accepted.push(copied);
            if self.accepted.len() == 2 {
                Ok(PayloadCopyBatchPostCopy::AcceptedStop("stop"))
            } else {
                Ok(PayloadCopyBatchPostCopy::Accepted)
            }
        }
    }

    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("prefix-batch-copy", 0);

    producer.write(b"first").expect("write first");
    producer.write(b"second").expect("write second");
    producer.write(b"third").expect("write third");

    let start_cursor = consumer.cursor_snapshot();
    let mut prefix = [0u8; 4];
    let mut accepted = Vec::new();
    let mut handler = StopAfterTwo {
        accepted: &mut accepted,
    };
    let outcome = consumer
        .try_copy_payload_batch_with_prefix_copier_fallible(&mut prefix, 8, &mut handler)
        .expect("batch copy");
    assert_eq!(consumer.cursor_snapshot(), start_cursor);
    assert_eq!(outcome.accepted_records(), 2);
    assert_eq!(outcome.commit().expect("batch commit").records(), 2);

    let (accepted_records, commit, terminal) = outcome.into_parts();
    assert_eq!(accepted_records, 2);
    assert_eq!(terminal, PayloadCopyBatchTerminal::AcceptedStop("stop"));
    assert_eq!(accepted, vec![b"first".to_vec(), b"second".to_vec()]);

    let stats = consumer.commit_payload_copy_batch(commit.expect("batch commit"));
    assert_eq!(stats.records, 2);
    assert_eq!(stats.payload_bytes_total, 11);
    assert_ne!(consumer.cursor_snapshot(), start_cursor);

    let mut out = [0u8; 8];
    let read = consumer.try_read_status(&mut out).expect("read third");
    assert_eq!(read, ReadStatus::Record { len: 5 });
    assert_eq!(&out[..5], b"third");
}

#[test]
fn payload_prefix_batch_copy_aborts_copied_value_on_overflow_after_expected() {
    struct OverflowAfterCopy<'a> {
        producer: &'a mut fastqueue::Producer,
        aborted_payload_bytes: &'a std::sync::atomic::AtomicUsize,
    }

    impl PayloadCopyBatchHandler for OverflowAfterCopy<'_> {
        type Copied = Vec<u8>;
        type Terminal = ();
        type Error = &'static str;

        fn copy_payload(
            &mut self,
            prefix: fastqueue::PayloadPrefix<'_>,
            copier: fastqueue::PayloadCopier<'_>,
        ) -> Result<PayloadCopyBatchAction<Self::Copied, Self::Terminal>, Self::Error> {
            let mut out = vec![0u8; prefix.len()];
            copier.copy_to(&mut out).map_err(|_| "copy failed")?;
            for _ in 0..16 {
                self.producer
                    .write(&[0xAB; 32])
                    .map_err(|_| "overwrite write failed")?;
            }
            Ok(PayloadCopyBatchAction::Copied(out))
        }

        fn accept_copied(
            &mut self,
            _copied: Self::Copied,
        ) -> Result<PayloadCopyBatchPostCopy<Self::Terminal>, Self::Error> {
            panic!("overflow-after should abort before metadata acceptance")
        }

        fn abort_copied(&mut self, copied: Self::Copied) {
            self.aborted_payload_bytes
                .fetch_add(copied.len(), std::sync::atomic::Ordering::Relaxed);
        }
    }

    let queue = FastQueue::create(
        FastQueueConfig::new(512)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(64),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("prefix-batch-overflow-after", 0);

    producer.write(b"first").expect("write first");
    let aborted_payload_bytes = std::sync::atomic::AtomicUsize::new(0);
    let mut prefix = [0u8; 5];
    let mut handler = OverflowAfterCopy {
        producer: &mut producer,
        aborted_payload_bytes: &aborted_payload_bytes,
    };
    let err = consumer
        .try_copy_payload_batch_with_prefix_copier_fallible(&mut prefix, 1, &mut handler)
        .expect_err("post-copy overwrite should fail");
    assert!(matches!(
        err,
        PayloadCopyError::FastQueue(ReadError::OverflowAfter)
    ));
    assert_eq!(
        aborted_payload_bytes.load(std::sync::atomic::Ordering::Relaxed),
        5
    );
}

#[test]
fn payload_copier_callback_error_does_not_advance_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut producer = queue.producer().expect("producer");
    let mut consumer = queue.consumer_with_cursor("selected-copy-error", 0);

    producer.write(b"still-readable").expect("write");
    let start_cursor = consumer.cursor_snapshot();
    let err = consumer
        .try_read_status_with_payload_copier(|_, _| {
            Err(ReadError::OutputTooSmall {
                required: 16,
                available: 4,
            })
        })
        .expect_err("callback error");
    assert!(matches!(err, ReadError::OutputTooSmall { .. }));
    assert_eq!(consumer.cursor_snapshot(), start_cursor);

    let mut out = [0u8; 16];
    let read = consumer.try_read_status(&mut out).expect("read");
    assert_eq!(read, ReadStatus::Record { len: 14 });
    assert_eq!(&out[..14], b"still-readable");
}

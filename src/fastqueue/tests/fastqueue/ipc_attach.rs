#![allow(deprecated)]

use fastqueue::{AttachOptions, FastQueue, FastQueueConfig, FastQueueError, ReadStatus};

#[cfg(unix)]
use fastqueue::AttachHandle;
#[cfg(unix)]
use std::os::fd::RawFd;

#[cfg(unix)]
const CHILD_MODE_ENV: &str = "FASTQUEUE_CHILD_MODE";
#[cfg(unix)]
const CHILD_FD_ENV: &str = "FASTQUEUE_CHILD_FD";
#[cfg(unix)]
const CHILD_MAP_LEN_ENV: &str = "FASTQUEUE_CHILD_MAP_LEN";
#[cfg(unix)]
const CHILD_COUNT_ENV: &str = "FASTQUEUE_CHILD_COUNT";
#[cfg(unix)]
const CHILD_EXPECT_ENV: &str = "FASTQUEUE_CHILD_EXPECT";

#[test]
fn child_entry() {
    #[cfg(unix)]
    {
        let mode = std::env::var(CHILD_MODE_ENV).unwrap_or_default();
        if mode.is_empty() {
            return;
        }

        let fd: RawFd = std::env::var(CHILD_FD_ENV)
            .expect("fd env")
            .parse()
            .expect("fd parse");
        let map_len: usize = std::env::var(CHILD_MAP_LEN_ENV)
            .expect("map len env")
            .parse()
            .expect("map len parse");

        // SAFETY: parent explicitly passed an owned inherited FD to this child.
        let handle = unsafe { AttachHandle::from_raw_fd(fd, map_len) };
        let queue = FastQueue::attach(handle, AttachOptions::default()).expect("child attach");

        if mode == "write_seq" {
            let count: u32 = std::env::var(CHILD_COUNT_ENV)
                .expect("count env")
                .parse()
                .expect("count parse");
            let mut producer = queue.producer().expect("child producer");
            for i in 0..count {
                producer.write(&i.to_le_bytes()).expect("child write");
            }
            return;
        }

        if mode == "producer_probe" {
            let expect = std::env::var(CHILD_EXPECT_ENV).expect("expect env");
            let result = queue.producer();
            match (expect.as_str(), result) {
                ("ok", Ok(_producer)) => {}
                ("already_attached", Err(FastQueueError::ProducerAlreadyAttached)) => {}
                ("ok", Err(err)) => panic!("expected producer success, got error: {err}"),
                ("already_attached", Ok(_)) => {
                    panic!("expected producer already attached failure, got success")
                }
                (other, _) => panic!("unsupported CHILD_EXPECT value: {other}"),
            }
            return;
        }

        if mode == "producer_abort" {
            let _producer = queue.producer().expect("child producer");
            std::process::abort();
        }

        panic!("unsupported child mode: {mode}");
    }
}

#[test]
fn explicit_handle_required() {
    let err = FastQueue::attach_implicit_discovery()
        .err()
        .expect("implicit discovery must fail");
    assert!(matches!(err, FastQueueError::ImplicitDiscoveryForbidden));
}

#[test]
fn implicit_discovery_rejected() {
    let err = FastQueue::attach_implicit_discovery()
        .err()
        .expect("implicit discovery must fail");
    assert!(matches!(err, FastQueueError::ImplicitDiscoveryForbidden));
}

#[test]
fn same_process_attach_enforces_single_producer_lease() {
    let queue = FastQueue::create(
        FastQueueConfig::new(16 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let producer = queue.producer().expect("producer");

    let handle = queue.export_handle().expect("export handle");
    let attached = FastQueue::attach(handle, AttachOptions::default()).expect("attach");
    assert_eq!(queue.queue_instance_id(), attached.queue_instance_id());
    let err = match attached.producer() {
        Ok(_) => panic!("second producer in same process must fail"),
        Err(err) => err,
    };
    assert!(matches!(err, FastQueueError::ProducerAlreadyAttached));

    drop(producer);
    let _producer_after_drop = attached
        .producer()
        .expect("producer should attach after prior producer drop");
}

#[test]
fn dropping_exported_handle_does_not_release_live_producer_lease() {
    let queue = FastQueue::create(
        FastQueueConfig::new(16 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");
    let _producer = queue.producer().expect("producer");

    drop(queue.export_handle().expect("export handle"));

    let attached = FastQueue::attach(
        queue.export_handle().expect("export second handle"),
        AttachOptions::default(),
    )
    .expect("attach");
    let err = match attached.producer() {
        Ok(_) => panic!("closing an exported handle must not release producer lease"),
        Err(err) => err,
    };
    assert!(matches!(err, FastQueueError::ProducerAlreadyAttached));
}

#[test]
fn default_attach_accepts_geometry_sized_payloads() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(2048),
    )
    .expect("queue create");
    let mut producer = queue.producer().expect("producer");
    let payload = [0xA5u8; 2048];
    producer.write(&payload).expect("write");

    let attached = FastQueue::attach(
        queue.export_handle().expect("export"),
        AttachOptions::default(),
    )
    .expect("attach");
    let mut consumer = attached.consumer_with_cursor("attached-default", 0);
    let mut out = [0u8; 2048];
    let status = consumer
        .try_read_status(&mut out)
        .expect("default attach must not cap valid frames at 1KiB");
    assert_eq!(status, ReadStatus::Record { len: payload.len() });
    assert_eq!(&out[..payload.len()], payload.as_slice());
}

#[cfg(unix)]
#[test]
fn cross_process_explicit_handle_required() {
    let queue = FastQueue::create(
        FastQueueConfig::new(16 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut consumer = queue.consumer_with_cursor("parent", 0);

    let handle = queue.export_handle().expect("export handle");
    let (fd, map_len) = handle.into_raw_parts();

    let status = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .arg("--nocapture")
        .arg("--exact")
        .arg("ipc_attach::child_entry")
        .env(CHILD_MODE_ENV, "write_seq")
        .env(CHILD_FD_ENV, fd.to_string())
        .env(CHILD_MAP_LEN_ENV, map_len.to_string())
        .env(CHILD_COUNT_ENV, "32")
        .status()
        .expect("spawn child");

    unsafe {
        libc::close(fd);
    }

    assert!(status.success());

    let mut out = [0u8; 32];
    for i in 0..32u32 {
        let n = consumer.try_read(&mut out).expect("read");
        assert_eq!(n, 4);
        assert_eq!(u32::from_le_bytes(out[..4].try_into().expect("bytes")), i);
    }
}

#[cfg(unix)]
#[test]
fn mapping_len_too_small_rejected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(256),
    )
    .expect("queue create");

    let handle = queue.export_handle().expect("export");
    let (fd, map_len) = handle.into_raw_parts();
    let required_min = queue.header_bytes() + queue.queue_bytes();
    assert!(map_len >= required_min);

    // SAFETY: `fd` is currently owned by this process and consumed by AttachHandle.
    let bad = unsafe { AttachHandle::from_raw_fd(fd, required_min - 1) };
    let err = FastQueue::attach(bad, AttachOptions::default())
        .err()
        .expect("attach must fail");
    assert!(matches!(err, FastQueueError::MappingTooSmall { .. }));
}

#[cfg(unix)]
#[test]
fn header_validation_fail_closed() {
    // reserved1 != 0
    {
        let queue = FastQueue::create(
            FastQueueConfig::new(4096)
                .with_block_alignment(8)
                .with_write_block_bytes(0)
                .with_max_payload_bytes(256),
        )
        .expect("queue create");
        queue.debug_write_header_u32_for_test(8, 1);

        let handle = queue.export_handle().expect("export");
        let err = FastQueue::attach(handle, AttachOptions::default())
            .err()
            .expect("attach fail");
        assert!(matches!(
            err,
            FastQueueError::InvalidReserved {
                field: "reserved1",
                value: 1
            }
        ));
    }

    // invalid write_block_bytes invariants
    {
        let queue = FastQueue::create(
            FastQueueConfig::new(4096)
                .with_block_alignment(8)
                .with_write_block_bytes(0)
                .with_max_payload_bytes(256),
        )
        .expect("queue create");
        queue.debug_write_header_u32_for_test(20, 3);

        let handle = queue.export_handle().expect("export");
        let err = FastQueue::attach(handle, AttachOptions::default())
            .err()
            .expect("attach fail");
        assert!(matches!(err, FastQueueError::InvalidWriteBlockBytes(3)));
    }

    // invalid header_bytes alignment
    {
        let queue = FastQueue::create(
            FastQueueConfig::new(4096)
                .with_block_alignment(8)
                .with_write_block_bytes(0)
                .with_max_payload_bytes(256),
        )
        .expect("queue create");
        queue.debug_write_header_u32_for_test(4, (queue.header_bytes() as u32) + 4);

        let handle = queue.export_handle().expect("export");
        let err = FastQueue::attach(handle, AttachOptions::default())
            .err()
            .expect("attach fail");
        assert!(matches!(err, FastQueueError::InvalidHeaderBytes { .. }));
    }
}

#[cfg(unix)]
#[test]
fn counter_sanity_snapshot_is_best_effort() {
    let queue = FastQueue::create(
        FastQueueConfig::new(4096)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(256),
    )
    .expect("queue create");

    queue.debug_set_counters_for_test(100, 10);

    let handle = queue.export_handle().expect("export");
    let attached = FastQueue::attach(handle, AttachOptions::default()).expect("attach");
    let _consumer = attached.consumer("tail");
}

#[cfg(unix)]
#[test]
fn producer_reattach_uses_committed_tail_when_write_counter_ahead() {
    let queue = FastQueue::create(
        FastQueueConfig::new(16 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(1024)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let mut p1 = queue.producer().expect("producer1");
    p1.write(b"first").expect("write first");
    let (read_before, write_before) = queue.counters();
    assert!(write_before >= read_before);
    assert!(write_before > read_before);
    drop(p1);

    let handle = queue.export_handle().expect("export");
    let attached = FastQueue::attach(handle, AttachOptions::default()).expect("attach");
    let mut p2 = attached.producer().expect("producer2");
    p2.write(b"second").expect("write second");

    let mut consumer = queue.consumer_with_cursor("c", 0);
    let mut out = [0u8; 64];
    let n1 = consumer.try_read(&mut out).expect("read1");
    assert_eq!(&out[..n1], b"first");
    let n2 = consumer.try_read(&mut out).expect("read2");
    assert_eq!(&out[..n2], b"second");
}

#[cfg(unix)]
#[test]
fn cross_process_single_producer_lease_enforced() {
    let queue = FastQueue::create(
        FastQueueConfig::new(16 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let parent_producer = queue.producer().expect("parent producer");

    let handle_a = queue.export_handle().expect("export handle a");
    let (fd_a, map_len_a) = handle_a.into_raw_parts();
    let status_a = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .arg("--nocapture")
        .arg("--exact")
        .arg("ipc_attach::child_entry")
        .env(CHILD_MODE_ENV, "producer_probe")
        .env(CHILD_EXPECT_ENV, "already_attached")
        .env(CHILD_FD_ENV, fd_a.to_string())
        .env(CHILD_MAP_LEN_ENV, map_len_a.to_string())
        .status()
        .expect("spawn child a");
    unsafe {
        libc::close(fd_a);
    }
    assert!(status_a.success());

    drop(parent_producer);

    let handle_b = queue.export_handle().expect("export handle b");
    let (fd_b, map_len_b) = handle_b.into_raw_parts();
    let status_b = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .arg("--nocapture")
        .arg("--exact")
        .arg("ipc_attach::child_entry")
        .env(CHILD_MODE_ENV, "producer_probe")
        .env(CHILD_EXPECT_ENV, "ok")
        .env(CHILD_FD_ENV, fd_b.to_string())
        .env(CHILD_MAP_LEN_ENV, map_len_b.to_string())
        .status()
        .expect("spawn child b");
    unsafe {
        libc::close(fd_b);
    }
    assert!(status_b.success());
}

#[cfg(unix)]
#[test]
fn cross_process_producer_lease_released_after_child_abort_expected() {
    let queue = FastQueue::create(
        FastQueueConfig::new(16 * 1024)
            .with_block_alignment(8)
            .with_write_block_bytes(0)
            .with_max_payload_bytes(512),
    )
    .expect("queue create");

    let handle_a = queue.export_handle().expect("export handle a");
    let (fd_a, map_len_a) = handle_a.into_raw_parts();
    let status_a = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .arg("--nocapture")
        .arg("--exact")
        .arg("ipc_attach::child_entry")
        .env(CHILD_MODE_ENV, "producer_abort")
        .env(CHILD_FD_ENV, fd_a.to_string())
        .env(CHILD_MAP_LEN_ENV, map_len_a.to_string())
        .status()
        .expect("spawn aborting child");
    unsafe {
        libc::close(fd_a);
    }
    assert!(!status_a.success());

    let handle_b = queue.export_handle().expect("export handle b");
    let (fd_b, map_len_b) = handle_b.into_raw_parts();
    let status_b = std::process::Command::new(std::env::current_exe().expect("current exe"))
        .arg("--nocapture")
        .arg("--exact")
        .arg("ipc_attach::child_entry")
        .env(CHILD_MODE_ENV, "producer_probe")
        .env(CHILD_EXPECT_ENV, "ok")
        .env(CHILD_FD_ENV, fd_b.to_string())
        .env(CHILD_MAP_LEN_ENV, map_len_b.to_string())
        .status()
        .expect("spawn probe child");
    unsafe {
        libc::close(fd_b);
    }
    assert!(status_b.success());
}

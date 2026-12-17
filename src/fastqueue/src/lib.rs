#![deny(unsafe_code)]
#![deny(rustdoc::broken_intra_doc_links)]
#![warn(missing_docs)]

//! Low-latency shared-memory SPMC queue with explicit-handle attach.
//!
//! # Example
//! ```
//! use fastqueue::FastQueue;
//! use fastqueue::FastQueueConfig;
//! use fastqueue::ReadStatus;
//!
//! let queue = FastQueue::create(FastQueueConfig::new(8 * 1024)).unwrap();
//! let mut producer = queue.producer().unwrap();
//! let mut consumer = queue.consumer("example");
//!
//! producer.write(b"hello").unwrap();
//! let mut out = [0u8; 16];
//! let ReadStatus::Record { len: n } = consumer.try_read_status(&mut out).unwrap() else {
//!     panic!("expected record");
//! };
//! assert_eq!(&out[..n], b"hello");
//! ```

#[cfg(all(feature = "overwrite_permitted", feature = "no_overwrite"))]
compile_error!(
    "fastqueue backend features are mutually exclusive: enable only one of `overwrite_permitted` or `no_overwrite`"
);

#[cfg(not(any(feature = "overwrite_permitted", feature = "no_overwrite")))]
compile_error!(
    "fastqueue requires exactly one backend feature: `overwrite_permitted` (default) or `no_overwrite`"
);

#[cfg(not(target_has_atomic = "64"))]
compile_error!("fastqueue requires target_has_atomic=\"64\" for shared counters");

#[cfg(all(feature = "overwrite_permitted", not(target_has_atomic = "32")))]
compile_error!(
    "fastqueue overwrite_permitted backend requires target_has_atomic=\"32\" for AtomicU32 payload copy"
);

#[cfg(all(feature = "overwrite_permitted", not(target_arch = "x86_64")))]
compile_error!(
    "fastqueue overwrite_permitted backend is currently supported only on x86_64/TSO targets; non-TSO targets require a separate post-copy overwrite-ordering proof"
);

mod abi;
mod atomic_copy;
mod consumer;
mod error;
mod metrics;
mod producer;
mod queue;
mod record;
mod shm;

pub use abi::{
    align_up_checked, is_power_of_two_u32, record_stride as record_stride_bytes, FastQueueConfig,
    CACHE_LINE_BYTES, FASTQUEUE_MAGIC_FQ00, HEADER_BYTES,
};
pub use consumer::{
    Consumer, PayloadCopier, PayloadCopyAction, PayloadCopyBatchAction, PayloadCopyBatchCommit,
    PayloadCopyBatchCommitStats, PayloadCopyBatchHandler, PayloadCopyBatchOutcome,
    PayloadCopyBatchPostCopy, PayloadCopyBatchTerminal, PayloadCopyCommit, PayloadCopyError,
    PayloadCopyHandler, PayloadCopyInstrumentationPhase, PayloadCopyOutcome, PayloadPrefix,
    PayloadPrefixCopyToken, PeekCopyStatus, PeekStatus, ReadStatus,
};
pub use error::{FastQueueError, ReadError, SharedProducerWriteError, WriteError};
pub use metrics::ConsumerMetricsSnapshot;
#[cfg(feature = "no_overwrite")]
pub use producer::Reservation;
pub use producer::{Producer, SharedProducer};
pub use queue::{AttachOptions, FastQueue};
pub use shm::AttachHandle;

/// Active FastQueue copy backend kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyBackendKind {
    /// Overwrite-permitted backend with atomic-copy payload transfers.
    OverwritePermitted,
    /// No-overwrite backend with caller-asserted safety preconditions.
    NoOverwrite,
}

/// Return the compile-time selected copy backend kind.
pub const fn copy_backend_kind() -> CopyBackendKind {
    #[cfg(feature = "overwrite_permitted")]
    {
        return CopyBackendKind::OverwritePermitted;
    }
    #[cfg(feature = "no_overwrite")]
    {
        return CopyBackendKind::NoOverwrite;
    }
    #[allow(unreachable_code)]
    CopyBackendKind::OverwritePermitted
}

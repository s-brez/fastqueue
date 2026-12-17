//! UI-003: consumer cursor/pointer arithmetic and overflow-safe reads.

use std::sync::atomic::{compiler_fence, Ordering};
use std::sync::Arc;

use crate::abi::{record_stride, HEADER_BYTES};
use crate::atomic_copy;
use crate::error::ReadError;
use crate::metrics::ConsumerMetricsSnapshot;
use crate::queue::SharedQueue;
use crate::record;

mod copy_impl;
mod copy_ring;
mod payload;
mod public_api;
mod read_impl;
mod state;
mod status;

use copy_ring::{
    copy_payload_range_from_ring, copy_payload_range_from_ring_aligned_observing,
    copy_payload_range_from_ring_observing,
};
pub use payload::{
    PayloadCopier, PayloadCopyAction, PayloadCopyBatchAction, PayloadCopyBatchCommit,
    PayloadCopyBatchCommitStats, PayloadCopyBatchHandler, PayloadCopyBatchOutcome,
    PayloadCopyBatchPostCopy, PayloadCopyBatchTerminal, PayloadCopyCommit, PayloadCopyError,
    PayloadCopyHandler, PayloadCopyInstrumentationPhase, PayloadCopyOutcome, PayloadPrefix,
    PayloadPrefixCopyToken,
};
pub use state::Consumer;
use state::ReadableRecord;
pub use status::{PeekCopyStatus, PeekStatus, ReadStatus};

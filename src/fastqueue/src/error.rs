//! FastQueue typed errors.

use thiserror::Error;

/// Errors returned by queue setup, mapping, attach, and producer/consumer creation.
#[derive(Debug, Error)]
pub enum FastQueueError {
    /// The provided queue configuration violates a normative invariant.
    #[error("invalid FastQueue configuration: {0}")]
    InvalidConfig(&'static str),
    /// The provided mapping is too small for the declared header+queue bytes.
    #[error("mapping too small: mapping_len={mapping_len} required_len={required_len}")]
    MappingTooSmall {
        /// Mapping length in bytes.
        mapping_len: usize,
        /// Required minimum length (`header_bytes + queue_bytes`).
        required_len: usize,
    },
    /// The mapping header magic does not match the FastQueue v1 constant.
    #[error("invalid FastQueue magic: expected=0x{expected:08x} found=0x{found:08x}")]
    InvalidMagic {
        /// Expected `FQ00` magic.
        expected: u32,
        /// Value found in the mapping.
        found: u32,
    },
    /// `header_bytes` validation failed.
    #[error("invalid header_bytes={header_bytes}: {reason}")]
    InvalidHeaderBytes {
        /// The value loaded from shared memory.
        header_bytes: u32,
        /// Human-readable reason.
        reason: &'static str,
    },
    /// Reserved fields must be zero.
    #[error("reserved field {field} must be zero, found {value}")]
    InvalidReserved {
        /// Field name.
        field: &'static str,
        /// Non-zero value observed.
        value: u32,
    },
    /// `block_alignment` validation failed.
    #[error("invalid block_alignment={0}: must be power-of-two and >= 8")]
    InvalidBlockAlignment(u32),
    /// `queue_bytes` validation failed.
    #[error("invalid queue_bytes={queue_bytes} for block_alignment={block_alignment}")]
    InvalidQueueBytes {
        /// Queue bytes from config/header.
        queue_bytes: u32,
        /// Block alignment from config/header.
        block_alignment: u32,
    },
    /// `write_block_bytes` validation failed.
    #[error("invalid write_block_bytes={0}: must be 0 or power-of-two multiple of block_alignment and <= queue_bytes")]
    InvalidWriteBlockBytes(u32),
    /// `max_payload_bytes` validation failed.
    #[error("invalid max_payload_bytes={max_payload_bytes} for queue_bytes={queue_bytes} block_alignment={block_alignment}")]
    InvalidMaxPayload {
        /// Configured maximum payload.
        max_payload_bytes: u32,
        /// Queue capacity.
        queue_bytes: u32,
        /// Alignment bytes.
        block_alignment: u32,
    },
    /// The best-effort attach counter snapshot remained malformed across retries.
    #[error("malformed counter snapshot after retries: read_counter={read_counter} write_counter={write_counter}")]
    CounterSnapshotInvalid {
        /// `read_counter` value.
        read_counter: u64,
        /// `write_counter` value.
        write_counter: u64,
    },
    /// A target/platform precondition is unsupported.
    #[error("unsupported platform/path: {0}")]
    UnsupportedPlatform(&'static str),
    /// The queue is configured to require double mapping but the platform/setup could not establish it.
    #[error("double mapping required but unavailable")]
    DoubleMappingRequired,
    /// Explicit-handle-only attach contract was violated.
    #[error("implicit shared-memory discovery is forbidden; attach requires an explicit handle")]
    ImplicitDiscoveryForbidden,
    /// A producer has already been attached to this queue instance.
    #[error("single-producer contract violated: producer already attached")]
    ProducerAlreadyAttached,
    /// Generic OS error with context.
    #[error("{context}: {message}")]
    Os {
        /// Operation context.
        context: &'static str,
        /// OS error message.
        message: String,
    },
    /// Overwrite-permitted mode requires lock-free `AtomicU32` and `AtomicU64`.
    #[error("overwrite-permitted mode requires lock-free AtomicU32 on this target")]
    AtomicU32NotLockFree,
    /// FastQueue counters require lock-free `AtomicU64`.
    #[error("FastQueue requires lock-free AtomicU64 counters on this target")]
    AtomicU64NotLockFree,
}

impl FastQueueError {
    pub(crate) fn os(context: &'static str, err: std::io::Error) -> Self {
        Self::Os {
            context,
            message: err.to_string(),
        }
    }
}

/// Errors produced by producer write operations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WriteError {
    /// Payload is larger than configured bound.
    #[error("payload too large: payload_len={payload_len} max_payload_bytes={max_payload_bytes}")]
    PayloadTooLarge {
        /// Input payload length.
        payload_len: usize,
        /// Configured maximum payload length.
        max_payload_bytes: usize,
    },
    /// Cursor arithmetic overflowed `u64`.
    #[error("producer cursor overflow")]
    CursorOverflow,
    /// Computed stride exceeds queue bytes and cannot be represented as valid record.
    #[error("record stride exceeds queue: stride={stride} queue_bytes={queue_bytes}")]
    StrideExceedsQueue {
        /// Computed stride in bytes.
        stride: usize,
        /// Queue bytes.
        queue_bytes: usize,
    },
}

/// Errors produced by shared producer write operations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SharedProducerWriteError {
    /// More than one writer attempted to use the single-producer endpoint.
    #[error("single-producer shared writer is already in use")]
    ConcurrentWrite,
    /// The underlying producer write failed.
    #[error(transparent)]
    Write(#[from] WriteError),
}

/// Errors produced by consumer read operations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// Producer has overwritten unread bytes before copy started.
    #[error("consumer overflow detected before copy")]
    Overflow,
    /// Producer may have overwritten bytes during copy; output is unspecified.
    #[error("consumer overflow detected after copy; output buffer may contain partial/unspecified bytes")]
    OverflowAfter,
    /// Invalid `payload_len`/stride/committed-fit; consumer resynced to tail.
    #[error("invalid record size detected; consumer resynced to tail")]
    InvalidSize,
    /// Output buffer is smaller than the record payload.
    #[error("output too small: required={required} available={available}")]
    OutputTooSmall {
        /// Required payload bytes.
        required: usize,
        /// Available output buffer bytes.
        available: usize,
    },
}

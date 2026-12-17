use super::*;

/// Result status for a non-blocking read attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadStatus {
    /// No committed record is currently available.
    NoData,
    /// One committed record was read successfully (length may be zero).
    Record {
        /// Record payload length in bytes.
        len: usize,
    },
}

/// Result status for a non-advancing payload-prefix peek.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeekStatus {
    /// No committed record is currently available.
    NoData,
    /// One committed record is available and a payload prefix was copied.
    Record {
        /// Full record payload length in bytes.
        len: usize,
        /// Prefix bytes copied into the caller output.
        copied: usize,
        /// Exclusive byte cursor for this complete FastQueue record.
        end_cursor: u64,
    },
}

/// Result status for a non-advancing payload-prefix peek that can later copy the
/// same validated record without repeating the record-header validation.
#[derive(Debug)]
pub enum PeekCopyStatus {
    /// No committed record is currently available.
    NoData,
    /// One committed record is available and a payload prefix was copied.
    Record {
        /// Full record payload length in bytes.
        len: usize,
        /// Prefix bytes copied into the caller output.
        copied: usize,
        /// Exclusive byte cursor for this complete FastQueue record.
        end_cursor: u64,
        /// Opaque token for a subsequent non-advancing payload copy.
        copy_token: PayloadPrefixCopyToken,
    },
}

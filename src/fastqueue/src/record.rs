//! UI-002: shared-buffer record/header access helpers.

use crate::abi::FastQueueHeaderPrefix;
use crate::atomic_copy;

/// Segment pair for single-map wrap handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PayloadSegments {
    /// First segment `(offset, len)`.
    pub(crate) first: (usize, usize),
    /// Optional wrapped second segment `(offset, len)`.
    pub(crate) second: Option<(usize, usize)>,
}

/// Computes payload copy segments for a record starting at `record_offset`.
#[inline(always)]
pub(crate) fn payload_segments(
    record_offset: usize,
    payload_len: usize,
    queue_bytes: usize,
) -> PayloadSegments {
    let payload_offset = record_offset + crate::abi::HEADER_BYTES;
    debug_assert!(payload_offset <= queue_bytes);

    if payload_offset + payload_len <= queue_bytes {
        PayloadSegments {
            first: (payload_offset, payload_len),
            second: None,
        }
    } else {
        let first_len = queue_bytes - payload_offset;
        let second_len = payload_len - first_len;
        PayloadSegments {
            first: (payload_offset, first_len),
            second: Some((0, second_len)),
        }
    }
}

/// Stores the record `payload_len` field.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn store_record_payload_len(
    buffer_base: *mut u8,
    record_offset: usize,
    payload_len: u32,
) {
    // SAFETY: caller provides a queue-backed base pointer and validated record
    // offset; pointer arithmetic stays within the mapped ring.
    let record_ptr = unsafe { buffer_base.add(record_offset) };
    atomic_copy::store_payload_len(record_ptr, payload_len);
}

/// Loads the record `payload_len` field.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn load_record_payload_len(buffer_base: *const u8, record_offset: usize) -> u32 {
    // SAFETY: caller provides a queue-backed base pointer and validated record
    // offset; pointer arithmetic stays within the mapped ring.
    let record_ptr = unsafe { buffer_base.add(record_offset) };
    atomic_copy::load_payload_len(record_ptr)
}

/// Reads a little-endian `u32` from header storage with unaligned semantics.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn read_header_u32(base: *const u8, offset: usize) -> u32 {
    // SAFETY: caller provides a valid mapped header base and in-bounds offset.
    let ptr = unsafe { base.add(offset) } as *const u32;
    // SAFETY: header fields are packed; unaligned loads are required/valid.
    u32::from_le(unsafe { core::ptr::read_unaligned(ptr) })
}

/// Writes a little-endian `u32` into header storage with unaligned semantics.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn write_header_u32(base: *mut u8, offset: usize, value: u32) {
    // SAFETY: caller provides a valid mapped header base and in-bounds offset.
    let ptr = unsafe { base.add(offset) } as *mut u32;
    // SAFETY: header fields are packed; unaligned stores are required/valid.
    unsafe { core::ptr::write_unaligned(ptr, value.to_le()) };
}

/// Reads a little-endian `u64` from header storage with unaligned semantics.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn read_header_u64(base: *const u8, offset: usize) -> u64 {
    // SAFETY: caller provides a valid mapped header base and in-bounds offset.
    let ptr = unsafe { base.add(offset) } as *const u64;
    // SAFETY: header fields are packed; unaligned loads are required/valid.
    u64::from_le(unsafe { core::ptr::read_unaligned(ptr) })
}

/// Writes a little-endian `u64` into header storage with unaligned semantics.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn write_header_u64(base: *mut u8, offset: usize, value: u64) {
    // SAFETY: caller provides a valid mapped header base and in-bounds offset.
    let ptr = unsafe { base.add(offset) } as *mut u64;
    // SAFETY: header fields are packed; unaligned stores are required/valid.
    unsafe { core::ptr::write_unaligned(ptr, value.to_le()) };
}

/// Loads the fixed prefix from mapping base.
#[inline(always)]
pub(crate) fn load_prefix(base: *const u8) -> FastQueueHeaderPrefix {
    FastQueueHeaderPrefix {
        magic: read_header_u32(base, 0),
        header_bytes: read_header_u32(base, 4),
        reserved1: read_header_u32(base, 8),
        queue_bytes: read_header_u32(base, 12),
        block_alignment: read_header_u32(base, 16),
        write_block_bytes: read_header_u32(base, 20),
        reserved0: read_header_u32(base, 24),
    }
}

/// Stores the fixed prefix into mapping base.
#[inline(always)]
pub(crate) fn store_prefix(base: *mut u8, prefix: FastQueueHeaderPrefix) {
    write_header_u32(base, 0, prefix.magic);
    write_header_u32(base, 4, prefix.header_bytes);
    write_header_u32(base, 8, prefix.reserved1);
    write_header_u32(base, 12, prefix.queue_bytes);
    write_header_u32(base, 16, prefix.block_alignment);
    write_header_u32(base, 20, prefix.write_block_bytes);
    write_header_u32(base, 24, prefix.reserved0);
}

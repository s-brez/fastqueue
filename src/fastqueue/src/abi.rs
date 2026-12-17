//! ABI constants, layout formulas, and queue configuration validation.

use core::mem::size_of;
use std::sync::atomic::AtomicU64;

use crate::error::FastQueueError;

/// FastQueue v1 magic (`'FQ00'` little-endian).
pub const FASTQUEUE_MAGIC_FQ00: u32 = 0x3030_5146;
/// Record header bytes (`u32 payload_len`).
pub const HEADER_BYTES: usize = 4;
/// Shared cache line bytes used by ABI layout.
pub const CACHE_LINE_BYTES: usize = 64;
/// Fixed-size header prefix bytes (7 x `u32`).
pub const FIXED_PREFIX_BYTES: usize = 28;

/// Fixed ABI prefix written at mapping base.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct FastQueueHeaderPrefix {
    pub(crate) magic: u32,
    pub(crate) header_bytes: u32,
    pub(crate) reserved1: u32,
    pub(crate) queue_bytes: u32,
    pub(crate) block_alignment: u32,
    pub(crate) write_block_bytes: u32,
    pub(crate) reserved0: u32,
}

/// Normative offset of `read_counter` from mapping base.
pub const READ_COUNTER_OFFSET: usize = align_up_const(FIXED_PREFIX_BYTES, CACHE_LINE_BYTES);
/// Normative offset of `write_counter` from mapping base.
pub const WRITE_COUNTER_OFFSET: usize = READ_COUNTER_OFFSET + CACHE_LINE_BYTES;
/// Minimum buffer offset (and minimum `header_bytes`).
pub const BUFFER_OFFSET_MIN: usize = align_up_const(
    WRITE_COUNTER_OFFSET + size_of::<AtomicU64>(),
    CACHE_LINE_BYTES,
);
/// FastQueue setup/configuration parameters.
#[derive(Debug, Clone)]
pub struct FastQueueConfig {
    /// Queue capacity in bytes.
    pub queue_bytes: u32,
    /// Record-stride alignment in bytes.
    pub block_alignment: u32,
    /// Optional write-counter reservation block size; 0 disables caching.
    pub write_block_bytes: u32,
    /// Maximum payload bytes allowed per record.
    pub max_payload_bytes: u32,
    /// Attempt optional double mapping of the buffer region.
    pub enable_double_mapping: bool,
    /// Require double mapping (fail closed if unavailable/ineligible).
    pub require_double_mapping: bool,
    /// Optional explicit header size for tests/tools; must satisfy all invariants.
    pub header_bytes_override: Option<u32>,
}

impl FastQueueConfig {
    /// Creates a config for a queue with default tuning knobs.
    pub fn new(queue_bytes: u32) -> Self {
        let max_payload_bytes = queue_bytes
            .saturating_sub(HEADER_BYTES as u32)
            .min(1024 * 1024);
        Self {
            queue_bytes,
            block_alignment: 8,
            write_block_bytes: 0,
            max_payload_bytes,
            enable_double_mapping: false,
            require_double_mapping: false,
            header_bytes_override: None,
        }
    }

    /// Enables optional double mapping.
    pub fn with_double_mapping(mut self, enable: bool) -> Self {
        self.enable_double_mapping = enable;
        self
    }

    /// Marks double mapping as required (fail closed when unavailable).
    pub fn with_required_double_mapping(mut self, required: bool) -> Self {
        self.require_double_mapping = required;
        self
    }

    /// Sets block alignment.
    pub fn with_block_alignment(mut self, block_alignment: u32) -> Self {
        self.block_alignment = block_alignment;
        self
    }

    /// Sets write-counter reservation block bytes.
    pub fn with_write_block_bytes(mut self, write_block_bytes: u32) -> Self {
        self.write_block_bytes = write_block_bytes;
        self
    }

    /// Sets maximum payload bytes.
    pub fn with_max_payload_bytes(mut self, max_payload_bytes: u32) -> Self {
        self.max_payload_bytes = max_payload_bytes;
        self
    }

    /// Sets explicit header bytes (tests/tools only).
    pub fn with_header_bytes_override(mut self, header_bytes_override: Option<u32>) -> Self {
        self.header_bytes_override = header_bytes_override;
        self
    }

    pub(crate) fn compute_layout(
        &self,
        mapping_granularity: usize,
    ) -> Result<QueueLayout, FastQueueError> {
        if mapping_granularity == 0 {
            return Err(FastQueueError::InvalidConfig(
                "mapping_granularity must be non-zero",
            ));
        }

        validate_atomic_requirements()?;

        if !is_power_of_two_u32(self.block_alignment) || self.block_alignment < 8 {
            return Err(FastQueueError::InvalidBlockAlignment(self.block_alignment));
        }
        if self.queue_bytes == 0
            || !self.queue_bytes.is_multiple_of(self.block_alignment)
            || self.queue_bytes < HEADER_BYTES as u32
        {
            return Err(FastQueueError::InvalidQueueBytes {
                queue_bytes: self.queue_bytes,
                block_alignment: self.block_alignment,
            });
        }

        if self.write_block_bytes != 0 {
            let w = self.write_block_bytes;
            if !is_power_of_two_u32(w)
                || !w.is_multiple_of(self.block_alignment)
                || w > self.queue_bytes
            {
                return Err(FastQueueError::InvalidWriteBlockBytes(w));
            }
        }

        if self.max_payload_bytes > self.queue_bytes - HEADER_BYTES as u32 {
            return Err(FastQueueError::InvalidMaxPayload {
                max_payload_bytes: self.max_payload_bytes,
                queue_bytes: self.queue_bytes,
                block_alignment: self.block_alignment,
            });
        }

        let header_bytes = match self.header_bytes_override {
            Some(v) => v as usize,
            None => {
                let mut base = BUFFER_OFFSET_MIN;
                base = align_up_checked(base, CACHE_LINE_BYTES)
                    .ok_or(FastQueueError::InvalidConfig("header_bytes overflow"))?;
                base = align_up_checked(base, self.block_alignment as usize)
                    .ok_or(FastQueueError::InvalidConfig("header_bytes overflow"))?;
                if self.enable_double_mapping {
                    base = align_up_checked(base, mapping_granularity)
                        .ok_or(FastQueueError::InvalidConfig("header_bytes overflow"))?;
                }
                base
            }
        };

        if header_bytes < BUFFER_OFFSET_MIN {
            return Err(FastQueueError::InvalidHeaderBytes {
                header_bytes: header_bytes as u32,
                reason: "header_bytes < BUFFER_OFFSET_MIN",
            });
        }
        if header_bytes % CACHE_LINE_BYTES != 0 {
            return Err(FastQueueError::InvalidHeaderBytes {
                header_bytes: header_bytes as u32,
                reason: "header_bytes not aligned to CACHE_LINE_BYTES",
            });
        }
        if header_bytes % self.block_alignment as usize != 0 {
            return Err(FastQueueError::InvalidHeaderBytes {
                header_bytes: header_bytes as u32,
                reason: "header_bytes % block_alignment != 0",
            });
        }

        let queue_bytes_usize = self.queue_bytes as usize;
        let max_payload_usize = self.max_payload_bytes as usize;
        let stride_max = record_stride(max_payload_usize, self.block_alignment as usize).ok_or(
            FastQueueError::InvalidMaxPayload {
                max_payload_bytes: self.max_payload_bytes,
                queue_bytes: self.queue_bytes,
                block_alignment: self.block_alignment,
            },
        )?;
        if stride_max > queue_bytes_usize {
            return Err(FastQueueError::InvalidMaxPayload {
                max_payload_bytes: self.max_payload_bytes,
                queue_bytes: self.queue_bytes,
                block_alignment: self.block_alignment,
            });
        }

        let queue_plus_header =
            header_bytes
                .checked_add(queue_bytes_usize)
                .ok_or(FastQueueError::InvalidConfig(
                    "header_bytes + queue_bytes overflow",
                ))?;
        let map_bytes = align_up_checked(queue_plus_header, mapping_granularity).ok_or(
            FastQueueError::InvalidConfig("map_bytes alignment overflow"),
        )?;

        let double_map_eligible = self.enable_double_mapping
            && header_bytes.is_multiple_of(mapping_granularity)
            && queue_bytes_usize.is_multiple_of(mapping_granularity);

        if self.require_double_mapping && !double_map_eligible {
            return Err(FastQueueError::DoubleMappingRequired);
        }

        let queue_bytes_u64 = self.queue_bytes as u64;
        let queue_mask = if queue_bytes_u64.is_power_of_two() {
            Some(queue_bytes_u64 - 1)
        } else {
            None
        };

        Ok(QueueLayout {
            queue_bytes: queue_bytes_usize,
            queue_bytes_u64,
            block_alignment: self.block_alignment as usize,
            write_block_bytes: self.write_block_bytes as usize,
            max_payload_bytes: max_payload_usize,
            header_bytes,
            map_bytes,
            double_map_requested: self.enable_double_mapping,
            double_map_required: self.require_double_mapping,
            double_map_eligible,
            queue_mask,
        })
    }
}

impl Default for FastQueueConfig {
    fn default() -> Self {
        Self::new(8 * 1024 * 1024)
    }
}

/// Setup-time computed queue layout.
#[derive(Debug, Clone)]
pub(crate) struct QueueLayout {
    pub(crate) queue_bytes: usize,
    pub(crate) queue_bytes_u64: u64,
    pub(crate) block_alignment: usize,
    pub(crate) write_block_bytes: usize,
    pub(crate) max_payload_bytes: usize,
    pub(crate) header_bytes: usize,
    pub(crate) map_bytes: usize,
    pub(crate) double_map_requested: bool,
    pub(crate) double_map_required: bool,
    pub(crate) double_map_eligible: bool,
    pub(crate) queue_mask: Option<u64>,
}

impl QueueLayout {
    pub(crate) fn is_double_map_eligible(&self) -> bool {
        self.double_map_requested && self.double_map_eligible
    }
}

/// Returns `true` if `value` is a power of two.
#[inline(always)]
pub const fn is_power_of_two_u32(value: u32) -> bool {
    value != 0 && (value & (value - 1)) == 0
}

/// Aligns `value` upward to the nearest multiple of `alignment`.
#[inline(always)]
pub const fn align_up_const(value: usize, alignment: usize) -> usize {
    let mask = alignment - 1;
    (value + mask) & !mask
}

/// Checked align-up helper.
#[inline(always)]
pub fn align_up_checked(value: usize, alignment: usize) -> Option<usize> {
    if alignment == 0 {
        return None;
    }
    let remainder = value % alignment;
    if remainder == 0 {
        Some(value)
    } else {
        value.checked_add(alignment - remainder)
    }
}

/// Computes record stride (`align_up(HEADER_BYTES + payload_len, block_alignment)`).
#[inline(always)]
pub fn record_stride(payload_len: usize, block_alignment: usize) -> Option<usize> {
    let total = HEADER_BYTES.checked_add(payload_len)?;
    align_up_checked(total, block_alignment)
}

pub(crate) fn validate_atomic_requirements() -> Result<(), FastQueueError> {
    if !cfg!(target_has_atomic = "64") {
        return Err(FastQueueError::AtomicU64NotLockFree);
    }
    #[cfg(feature = "overwrite_permitted")]
    {
        if !cfg!(target_has_atomic = "32") {
            return Err(FastQueueError::AtomicU32NotLockFree);
        }
    }
    Ok(())
}

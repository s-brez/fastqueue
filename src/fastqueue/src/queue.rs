//! Queue creation/attach and shared state.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::abi::{
    validate_atomic_requirements, FastQueueConfig, FastQueueHeaderPrefix, QueueLayout,
    BUFFER_OFFSET_MIN, FASTQUEUE_MAGIC_FQ00, FIXED_PREFIX_BYTES, HEADER_BYTES, READ_COUNTER_OFFSET,
};
use crate::consumer::Consumer;
use crate::error::FastQueueError;
use crate::producer::Producer;
use crate::record;
use crate::shm::{AttachHandle, SharedMapping};

/// Attach-time options for explicit-handle consumers/producers.
#[derive(Debug, Clone, Default)]
pub struct AttachOptions {
    /// Maximum payload bound enforced on reads/writes.
    ///
    /// `0` means derive the ABI geometry maximum from the attached queue. This
    /// is the safe default because attach must not reject valid producer frames.
    pub max_payload_bytes: u32,
    /// Attempt optional double mapping on attach.
    pub enable_double_mapping: bool,
    /// Require double mapping on attach.
    pub require_double_mapping: bool,
}

/// Safe FastQueue handle for producer/consumer attach.
#[derive(Clone)]
pub struct FastQueue {
    pub(crate) shared: Arc<SharedQueue>,
}

static PROCESS_PRODUCER_LEASES: OnceLock<Mutex<HashSet<u64>>> = OnceLock::new();
static QUEUE_INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);
// Private cold-path padding slot for same-process lease recursion guards. It is
// not part of the public ABI and is not validated on attach.
const PRIVATE_QUEUE_INSTANCE_ID_OFFSET: usize = 32;
const _: () = assert!(PRIVATE_QUEUE_INSTANCE_ID_OFFSET + 8 <= READ_COUNTER_OFFSET);

fn producer_leases() -> &'static Mutex<HashSet<u64>> {
    PROCESS_PRODUCER_LEASES.get_or_init(|| Mutex::new(HashSet::new()))
}

fn acquire_process_producer_lease(queue_instance_id: u64) -> Result<(), FastQueueError> {
    let mut guard = producer_leases()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !guard.insert(queue_instance_id) {
        return Err(FastQueueError::ProducerAlreadyAttached);
    }
    Ok(())
}

fn release_process_producer_lease(queue_instance_id: u64) {
    let mut guard = producer_leases()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.remove(&queue_instance_id);
}

fn next_queue_instance_id() -> u64 {
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let seq = QUEUE_INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed);
    let mixed = now_ns ^ seq.rotate_left(13) ^ ((std::process::id() as u64) << 32);
    if mixed == 0 {
        1
    } else {
        mixed
    }
}

impl FastQueue {
    /// Creates a queue mapping and initializes ABI header/counters.
    pub fn create(config: FastQueueConfig) -> Result<Self, FastQueueError> {
        let mapping_granularity = SharedMapping::mapping_granularity()?;
        let layout = config.compute_layout(mapping_granularity)?;
        let mut mapping = SharedMapping::create(&layout)?;
        mapping.ensure_double_mapping(&layout)?;

        initialize_header(&mut mapping, &layout);
        let shared = build_shared(mapping, layout)?;
        Ok(Self {
            shared: Arc::new(shared),
        })
    }

    /// Attaches via explicit OS handle; implicit discovery is forbidden.
    pub fn attach(handle: AttachHandle, options: AttachOptions) -> Result<Self, FastQueueError> {
        validate_atomic_requirements()?;
        let mapping_granularity = SharedMapping::mapping_granularity()?;
        let mut mapping = SharedMapping::attach(handle)?;
        if mapping.map_len < FIXED_PREFIX_BYTES {
            return Err(FastQueueError::MappingTooSmall {
                mapping_len: mapping.map_len,
                required_len: FIXED_PREFIX_BYTES,
            });
        }

        let prefix = record::load_prefix(mapping.header_base_ptr() as *const u8);
        validate_prefix(prefix)?;

        let max_payload_bytes = if options.max_payload_bytes == 0 {
            prefix.queue_bytes.saturating_sub(HEADER_BYTES as u32)
        } else {
            options.max_payload_bytes
        };
        let config = FastQueueConfig::new(prefix.queue_bytes)
            .with_block_alignment(prefix.block_alignment)
            .with_write_block_bytes(prefix.write_block_bytes)
            .with_max_payload_bytes(max_payload_bytes)
            .with_double_mapping(options.enable_double_mapping)
            .with_required_double_mapping(options.require_double_mapping)
            .with_header_bytes_override(Some(prefix.header_bytes));

        let layout = config.compute_layout(mapping_granularity)?;

        let required_len = layout.header_bytes.checked_add(layout.queue_bytes).ok_or(
            FastQueueError::InvalidConfig("header_bytes + queue_bytes overflow"),
        )?;
        if mapping.map_len < required_len {
            return Err(FastQueueError::MappingTooSmall {
                mapping_len: mapping.map_len,
                required_len,
            });
        }

        mapping.ensure_double_mapping(&layout)?;
        validate_counter_snapshot(&mapping)?;

        let shared = build_shared(mapping, layout)?;
        Ok(Self {
            shared: Arc::new(shared),
        })
    }

    /// Implicit discovery is not supported by design.
    pub fn attach_implicit_discovery() -> Result<Self, FastQueueError> {
        Err(FastQueueError::ImplicitDiscoveryForbidden)
    }

    /// Exports an explicit handle for cross-process attach.
    pub fn export_handle(&self) -> Result<AttachHandle, FastQueueError> {
        self.shared.mapping.export_handle()
    }

    /// Returns whether this queue currently uses a double-mapped buffer region.
    pub fn is_double_mapped(&self) -> bool {
        self.shared.mapping.double_mapped
    }

    /// Returns `true` when participant mappings are read-write for atomic counter access.
    pub fn participant_mapping_is_rw(&self) -> bool {
        self.shared.mapping.participant_rw
    }

    /// Returns configured queue bytes.
    pub fn queue_bytes(&self) -> usize {
        self.shared.layout.queue_bytes
    }

    /// Returns configured block alignment bytes.
    pub fn block_alignment(&self) -> usize {
        self.shared.layout.block_alignment
    }

    /// Returns configured write-counter block bytes.
    pub fn write_block_bytes(&self) -> usize {
        self.shared.layout.write_block_bytes
    }

    /// Returns configured max payload bytes.
    pub fn max_payload_bytes(&self) -> usize {
        self.shared.layout.max_payload_bytes
    }

    /// Returns header bytes currently used by this mapping.
    pub fn header_bytes(&self) -> usize {
        self.shared.layout.header_bytes
    }

    /// Returns mapping length in bytes.
    pub fn mapping_len(&self) -> usize {
        self.shared.mapping.map_len
    }

    /// Returns stable queue identity used for process-local producer lease enforcement.
    pub fn queue_instance_id(&self) -> u64 {
        self.shared.queue_instance_id
    }

    /// Creates the single producer endpoint.
    pub fn producer(&self) -> Result<Producer, FastQueueError> {
        let taken = self
            .shared
            .producer_taken
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err();
        if taken {
            return Err(FastQueueError::ProducerAlreadyAttached);
        }

        match self.shared.acquire_producer_lease() {
            Ok(()) => {}
            Err(err) => {
                self.shared.producer_taken.store(false, Ordering::Release);
                return Err(err);
            }
        };

        Ok(Producer::new(self.shared.clone()))
    }

    /// Attaches a consumer at the committed tail (`read_counter`).
    pub fn consumer(&self, consumer_label: impl Into<String>) -> Consumer {
        Consumer::new(self.shared.clone(), consumer_label.into(), None)
    }

    /// Attaches a consumer with optional explicit cursor (tests/tools only).
    ///
    /// Invalid cursors (outside committed window or misaligned) are resynced
    /// to committed tail.
    pub fn consumer_with_cursor(&self, consumer_label: impl Into<String>, cursor: u64) -> Consumer {
        Consumer::new(self.shared.clone(), consumer_label.into(), Some(cursor))
    }

    /// Returns shared counters for tests/diagnostics.
    pub fn counters(&self) -> (u64, u64) {
        (
            self.shared.read_counter().load(Ordering::Acquire),
            self.shared.write_counter().load(Ordering::Relaxed),
        )
    }

    /// Test-only header mutation helper (used for fail-closed attach tests).
    #[doc(hidden)]
    pub fn debug_write_header_u32_for_test(&self, offset: usize, value: u32) {
        record::write_header_u32(self.shared.mapping.header_base_ptr(), offset, value);
    }

    /// Test-only counter mutation helper (used by attach sanity tests).
    #[doc(hidden)]
    pub fn debug_set_counters_for_test(&self, read: u64, write: u64) {
        self.shared.read_counter().store(read, Ordering::Release);
        self.shared.write_counter().store(write, Ordering::Relaxed);
    }
}

pub(crate) struct SharedQueue {
    pub(crate) mapping: SharedMapping,
    pub(crate) layout: QueueLayout,
    pub(crate) producer_taken: AtomicBool,
    pub(crate) queue_instance_id: u64,
}

impl SharedQueue {
    #[inline(always)]
    pub(crate) fn read_counter(&self) -> &std::sync::atomic::AtomicU64 {
        self.mapping.read_counter()
    }

    #[inline(always)]
    pub(crate) fn write_counter(&self) -> &std::sync::atomic::AtomicU64 {
        self.mapping.write_counter()
    }

    #[inline(always)]
    pub(crate) fn buffer_base_ptr(&self) -> *mut u8 {
        self.mapping.buffer_base_ptr(self.layout.header_bytes)
    }

    #[inline(always)]
    pub(crate) fn is_double_mapped(&self) -> bool {
        self.mapping.double_mapped
    }

    #[inline(always)]
    pub(crate) fn offset_for_cursor(&self, cursor: u64) -> usize {
        if let Some(mask) = self.layout.queue_mask {
            (cursor & mask) as usize
        } else {
            (cursor % self.layout.queue_bytes_u64) as usize
        }
    }

    #[inline(always)]
    pub(crate) fn ptr_for_offset(&self, offset: usize) -> *const u8 {
        debug_assert!(offset < self.layout.queue_bytes);
        self.mapping
            .ptr_for_offset(self.layout.header_bytes, offset) as *const u8
    }

    #[inline(always)]
    pub(crate) fn ptr_for_offset_mut(&self, offset: usize) -> *mut u8 {
        debug_assert!(offset < self.layout.queue_bytes);
        self.mapping
            .ptr_for_offset(self.layout.header_bytes, offset)
    }

    #[inline(always)]
    pub(crate) fn ptr_for_contiguous_offset(&self, offset: usize) -> *const u8 {
        debug_assert!(self.mapping.double_mapped);
        debug_assert!(offset < self.layout.queue_bytes.saturating_mul(2));
        self.mapping
            .ptr_for_offset(self.layout.header_bytes, offset) as *const u8
    }

    #[inline(always)]
    pub(crate) fn ptr_for_contiguous_offset_mut(&self, offset: usize) -> *mut u8 {
        debug_assert!(self.mapping.double_mapped);
        debug_assert!(offset < self.layout.queue_bytes.saturating_mul(2));
        self.mapping
            .ptr_for_offset(self.layout.header_bytes, offset)
    }

    #[inline(always)]
    pub(crate) fn advance_offset(&self, offset: usize, stride: usize) -> usize {
        let mut next = offset + stride;
        if next >= self.layout.queue_bytes {
            next -= self.layout.queue_bytes;
        }
        next
    }

    #[inline(always)]
    pub(crate) fn acquire_producer_lease(&self) -> Result<(), FastQueueError> {
        acquire_process_producer_lease(self.queue_instance_id)?;
        if let Err(err) = self.mapping.acquire_producer_lease() {
            release_process_producer_lease(self.queue_instance_id);
            return Err(err);
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn release_producer_lease(&self) {
        self.mapping.release_producer_lease();
        release_process_producer_lease(self.queue_instance_id);
        self.producer_taken.store(false, Ordering::Release);
    }
}

fn initialize_header(mapping: &mut SharedMapping, layout: &QueueLayout) {
    let prefix = FastQueueHeaderPrefix {
        magic: FASTQUEUE_MAGIC_FQ00,
        header_bytes: layout.header_bytes as u32,
        reserved1: 0,
        queue_bytes: layout.queue_bytes as u32,
        block_alignment: layout.block_alignment as u32,
        write_block_bytes: layout.write_block_bytes as u32,
        reserved0: 0,
    };

    record::store_prefix(mapping.header_base_ptr(), prefix);
    record::write_header_u64(
        mapping.header_base_ptr(),
        PRIVATE_QUEUE_INSTANCE_ID_OFFSET,
        next_queue_instance_id(),
    );

    mapping.read_counter().store(0, Ordering::Release);
    mapping.write_counter().store(0, Ordering::Relaxed);
}

fn validate_prefix(prefix: FastQueueHeaderPrefix) -> Result<(), FastQueueError> {
    if prefix.magic != FASTQUEUE_MAGIC_FQ00 {
        return Err(FastQueueError::InvalidMagic {
            expected: FASTQUEUE_MAGIC_FQ00,
            found: prefix.magic,
        });
    }
    if prefix.reserved1 != 0 {
        return Err(FastQueueError::InvalidReserved {
            field: "reserved1",
            value: prefix.reserved1,
        });
    }
    if prefix.reserved0 != 0 {
        return Err(FastQueueError::InvalidReserved {
            field: "reserved0",
            value: prefix.reserved0,
        });
    }
    if prefix.header_bytes < BUFFER_OFFSET_MIN as u32 {
        return Err(FastQueueError::InvalidHeaderBytes {
            header_bytes: prefix.header_bytes,
            reason: "header_bytes < BUFFER_OFFSET_MIN",
        });
    }

    Ok(())
}

fn validate_counter_snapshot(mapping: &SharedMapping) -> Result<(), FastQueueError> {
    // Attach-time sanity is best-effort only: cross-process snapshots can race.
    for _ in 0..4 {
        let r = mapping.read_counter().load(Ordering::Acquire);
        let w = mapping.write_counter().load(Ordering::Relaxed);
        if r <= w {
            return Ok(());
        }
        std::hint::spin_loop();
    }

    Ok(())
}

fn build_shared(
    mapping: SharedMapping,
    layout: QueueLayout,
) -> Result<SharedQueue, FastQueueError> {
    if mapping.map_len < layout.header_bytes + layout.queue_bytes {
        return Err(FastQueueError::MappingTooSmall {
            mapping_len: mapping.map_len,
            required_len: layout.header_bytes + layout.queue_bytes,
        });
    }

    validate_counter_snapshot(&mapping)?;
    let private_queue_instance_id = record::read_header_u64(
        mapping.header_base_ptr() as *const u8,
        PRIVATE_QUEUE_INSTANCE_ID_OFFSET,
    );
    let queue_instance_id = if private_queue_instance_id == 0 {
        mapping.mapping_identity()?
    } else {
        private_queue_instance_id
    };

    Ok(SharedQueue {
        mapping,
        layout,
        producer_taken: AtomicBool::new(false),
        queue_instance_id,
    })
}

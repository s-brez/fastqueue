use super::*;

#[derive(Debug, Clone, Copy)]
pub(super) struct ReadableRecord {
    pub(super) start: u64,
    pub(super) start_plus: u64,
    pub(super) stride: usize,
    pub(super) payload_len: usize,
}

/// Consumer endpoint.
#[repr(align(64))]
pub struct Consumer {
    pub(super) shared: Arc<SharedQueue>,
    pub(super) consumer_label: String,
    pub(super) c_local: u64,
    pub(super) c_next: usize,
    pub(super) c_cached_read: u64,
    pub(super) overflow_total: u64,
    pub(super) invalid_size_total: u64,
    pub(super) last_resync_lag_bytes: u64,
    pub(super) queue_bytes: usize,
    pub(super) queue_bytes_u64: u64,
    pub(super) block_alignment: usize,
    pub(super) max_payload_bytes: usize,
    pub(super) double_mapped: bool,
    pub(super) attach_resynced: bool,
}

impl Consumer {
    pub(crate) fn new(
        shared: Arc<SharedQueue>,
        consumer_label: String,
        explicit_cursor: Option<u64>,
    ) -> Self {
        let tail = shared.read_counter().load(Ordering::Acquire);
        let queue_bytes_u64 = shared.layout.queue_bytes_u64;
        let block_alignment_u64 = shared.layout.block_alignment as u64;

        let (c_local, attach_resynced) = match explicit_cursor {
            None => (tail, false),
            Some(cursor) => {
                if cursor <= tail
                    && tail.wrapping_sub(cursor) <= queue_bytes_u64
                    && cursor % block_alignment_u64 == 0
                {
                    (cursor, false)
                } else {
                    (tail, true)
                }
            }
        };

        let c_next = shared.offset_for_cursor(c_local);
        Self {
            queue_bytes: shared.layout.queue_bytes,
            queue_bytes_u64,
            block_alignment: shared.layout.block_alignment,
            max_payload_bytes: shared.layout.max_payload_bytes,
            double_mapped: shared.is_double_mapped(),
            shared,
            consumer_label,
            c_local,
            c_next,
            c_cached_read: c_local,
            overflow_total: 0,
            invalid_size_total: 0,
            last_resync_lag_bytes: 0,
            attach_resynced,
        }
    }
}

impl Consumer {
    #[inline(always)]
    /// Returns the consumer local byte cursor.
    pub fn local_cursor(&self) -> u64 {
        self.c_local
    }

    /// Returns whether explicit cursor attach required Strategy-A resync.
    pub fn was_resynced_on_attach(&self) -> bool {
        self.attach_resynced
    }

    /// Returns `true` if this consumer cached non-counter queue config at attach/init.
    pub fn cached_config_matches_layout(&self) -> bool {
        self.queue_bytes == self.shared.layout.queue_bytes
            && self.block_alignment == self.shared.layout.block_alignment
            && self.max_payload_bytes == self.shared.layout.max_payload_bytes
            && self.queue_bytes_u64 == self.shared.layout.queue_bytes_u64
            && self.double_mapped == self.shared.is_double_mapped()
    }

    /// Returns lag and overwrite-lag counters without allocating/cloning labels.
    ///
    /// This is intended for hot-path-adjacent callers that only need numeric
    /// counters and do not need the owned metric label string.
    pub fn lag_bytes_snapshot(&self) -> (u64, u64) {
        let read_counter = self.shared.read_counter().load(Ordering::Acquire);
        let write_counter = self.shared.write_counter().load(Ordering::Relaxed);
        (
            read_counter.saturating_sub(self.c_local),
            write_counter.saturating_sub(self.c_local),
        )
    }

    /// Returns the consumer's current local cursor snapshot.
    #[inline]
    pub fn cursor_snapshot(&self) -> u64 {
        self.c_local
    }

    /// Returns the observed lag bytes that forced the last cold resync.
    #[cold]
    #[inline(never)]
    pub fn last_resync_lag_bytes_snapshot(&self) -> u64 {
        self.last_resync_lag_bytes
    }

    /// Returns a metrics snapshot with required metric names/semantics.
    pub fn metrics_snapshot(&self) -> ConsumerMetricsSnapshot {
        let (lag_bytes, overwrite_lag_bytes) = self.lag_bytes_snapshot();

        ConsumerMetricsSnapshot {
            consumer: self.consumer_label.clone(),
            fastqueue_consumer_lag_bytes: lag_bytes,
            fastqueue_consumer_overwrite_lag_bytes: overwrite_lag_bytes,
            fastqueue_overflow_total: self.overflow_total,
            fastqueue_invalid_size_total: self.invalid_size_total,
        }
    }

    /// Convenience wrapper for non-hot-path callers that prefer owned output.
    #[cfg(feature = "overwrite_permitted")]
    pub fn try_read_owned(&mut self, cap: usize) -> Result<Option<Vec<u8>>, ReadError> {
        let mut out = vec![0u8; cap];
        match self.try_read_status_impl(&mut out)? {
            ReadStatus::NoData => Ok(None),
            ReadStatus::Record { len } => {
                out.truncate(len);
                Ok(Some(out))
            }
        }
    }

    /// Convenience wrapper for non-hot-path callers that prefer owned output (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[allow(unsafe_code)]
    pub unsafe fn try_read_owned(&mut self, cap: usize) -> Result<Option<Vec<u8>>, ReadError> {
        let mut out = vec![0u8; cap];
        match self.try_read_status_impl(&mut out)? {
            ReadStatus::NoData => Ok(None),
            ReadStatus::Record { len } => {
                out.truncate(len);
                Ok(Some(out))
            }
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) fn overflow_cold(&mut self, start_cursor: u64, after_copy: bool) -> ReadError {
        self.last_resync_lag_bytes = self.observed_overwrite_lag_bytes(start_cursor);
        self.resync_to_tail();
        self.overflow_total = self.overflow_total.saturating_add(1);
        if after_copy {
            ReadError::OverflowAfter
        } else {
            ReadError::Overflow
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) fn invalid_size_cold(&mut self) -> ReadError {
        self.invalid_size_at_cold(self.c_local)
    }

    #[cold]
    #[inline(never)]
    pub(super) fn invalid_size_at_cold(&mut self, start_cursor: u64) -> ReadError {
        self.last_resync_lag_bytes = self.observed_overwrite_lag_bytes(start_cursor);
        self.resync_to_tail();
        self.invalid_size_total = self.invalid_size_total.saturating_add(1);
        ReadError::InvalidSize
    }

    #[cold]
    #[inline(never)]
    fn observed_overwrite_lag_bytes(&self, cursor: u64) -> u64 {
        let committed = self.shared.read_counter().load(Ordering::Acquire);
        let reserved = self.shared.write_counter().load(Ordering::Relaxed);
        committed
            .saturating_sub(cursor)
            .max(reserved.saturating_sub(cursor))
    }

    #[inline(always)]
    pub(super) fn resync_to_tail(&mut self) {
        let tail = self.shared.read_counter().load(Ordering::Acquire);
        self.c_local = tail;
        self.c_next = self.shared.offset_for_cursor(tail);
        self.c_cached_read = tail;
    }
}

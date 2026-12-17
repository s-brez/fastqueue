use super::*;

/// Prefix bytes and cursor facts for a validated current FastQueue payload.
#[derive(Debug, Clone, Copy)]
pub struct PayloadPrefix<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) payload_len: usize,
    pub(super) copied: usize,
    pub(super) end_cursor: u64,
}

impl<'a> PayloadPrefix<'a> {
    /// Copied prefix bytes. Length is `min(requested_prefix_len, payload_len)`.
    #[inline(always)]
    pub const fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Full payload length for the current FastQueue record.
    #[inline(always)]
    pub const fn len(&self) -> usize {
        self.payload_len
    }

    /// Returns `true` when the current FastQueue record has an empty payload.
    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.payload_len == 0
    }

    /// Prefix bytes copied into the caller output.
    #[inline(always)]
    pub const fn copied(&self) -> usize {
        self.copied
    }

    /// Exclusive byte cursor for this complete FastQueue record.
    #[inline(always)]
    pub const fn end_cursor(&self) -> u64 {
        self.end_cursor
    }
}

/// Caller decision from a prefix-exposed deferred-copy handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCopyAction<T> {
    /// The caller did not copy the payload and the consumer cursor must remain
    /// parked on the current FastQueue record.
    Deferred(T),
    /// The caller copied the payload into downstream-owned memory.
    Copied(T),
}

/// Internal FastQueue phase exposed to latency diagnostics during
/// prefix-copy handoff.
///
/// These phases are diagnostic-only hook points. They do not alter cursor,
/// overwrite, or durability semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCopyInstrumentationPhase {
    /// Record-header validation before any prefix bytes are exposed.
    RecordValidate,
    /// Prefix copy plus the overwrite check immediately after that prefix copy.
    PrefixCopyCheck,
    /// FastQueue-side dispatch into the downstream payload-copy callback.
    PayloadCallbackDispatch,
    /// Post-payload-copy overwrite check before downstream metadata acceptance.
    PostCopyCheck,
    /// Commit-token construction after the post-copy overwrite check succeeds.
    CommitTokenBuild,
    /// Full batched copy-loop driver envelope, used to separate FastQueue-side
    /// loop residual from the downstream no_bp adapter wrapper.
    BatchDriver,
    /// Batched copy-loop bookkeeping outside caller copy/accept callbacks.
    BatchBookkeeping,
}

/// Outcome from a prefix-exposed deferred-copy handoff.
#[derive(Debug)]
pub enum PayloadCopyOutcome<T> {
    /// The caller deferred without copying; no commit token is available.
    Deferred(T),
    /// The caller copied and FastQueue completed the post-copy overwrite check.
    Copied {
        /// Caller-owned value returned from the copy closure.
        value: T,
        /// Commit token to apply after downstream metadata acceptance.
        commit: PayloadCopyCommit,
    },
}

/// Handler for a single prefix-copy handoff that may need rollback if the
/// post-copy overwrite check fails.
pub trait PayloadCopyHandler {
    /// Caller-owned value produced after payload bytes are copied.
    type Copied;
    /// Caller-owned error type.
    type Error;
    /// Whether this handler needs diagnostic phase callbacks.
    ///
    /// Production handlers leave this disabled so the copy loop can
    /// monomorphize away timing hooks. Benchmark and test handlers that
    /// override the hook methods opt in explicitly.
    const PAYLOAD_COPY_INSTRUMENTATION_ENABLED: bool = false;

    /// Route and optionally copy the current FastQueue payload.
    fn copy_payload(
        &mut self,
        prefix: PayloadPrefix<'_>,
        copier: PayloadCopier<'_>,
    ) -> Result<PayloadCopyAction<Self::Copied>, Self::Error>;

    /// Start a diagnostic instrumentation phase.
    ///
    /// FastQueue treats the returned token as opaque and passes it back to
    /// [`Self::payload_copy_instrumentation_finish`]. The default implementation
    /// is a no-op so handlers that do not opt in compile to the existing
    /// hot-path shape after monomorphization.
    #[inline(always)]
    fn payload_copy_instrumentation_start(
        &mut self,
        _phase: PayloadCopyInstrumentationPhase,
    ) -> Option<u64> {
        None
    }

    /// Whether this specific handler instance is currently collecting
    /// diagnostic instrumentation.
    ///
    /// This is only queried when [`Self::PAYLOAD_COPY_INSTRUMENTATION_ENABLED`]
    /// is true. Production handlers keep the const disabled, so this branch is
    /// eliminated for normal hot-path monomorphizations.
    #[inline(always)]
    fn payload_copy_instrumentation_active(&self) -> bool {
        true
    }

    /// Finish a diagnostic instrumentation phase.
    ///
    /// This hook is called before FastQueue acts on the phase result, including
    /// fail-closed overwrite outcomes. Implementations must not mutate
    /// FastQueue-visible state.
    #[inline(always)]
    fn payload_copy_instrumentation_finish(
        &mut self,
        _phase: PayloadCopyInstrumentationPhase,
        _started_at: Option<u64>,
    ) {
    }

    /// Abort a copied payload that FastQueue cannot safely return to the caller,
    /// for example after a post-copy overwrite check fails.
    #[inline(always)]
    fn abort_copied(&mut self, copied: Self::Copied) {
        drop(copied);
    }
}

/// Caller decision from one record inside a batched prefix-copy handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCopyBatchAction<C, T> {
    /// The caller did not copy the current payload and the consumer cursor must
    /// remain parked on it. Any earlier accepted records in the batch can still
    /// be committed.
    Deferred(T),
    /// The caller copied the current payload into downstream-owned memory.
    Copied(C),
}

/// Downstream metadata decision after FastQueue's post-copy overwrite check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCopyBatchPostCopy<T> {
    /// Accept this copied record and continue scanning the batch.
    Accepted,
    /// Accept this copied record and stop the batch at this accepted boundary.
    AcceptedStop(T),
    /// Reject this copied record. Earlier accepted records can still be
    /// committed, but the current record must remain parked.
    Rejected(T),
}

/// Terminal condition from a batched prefix-copy handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCopyBatchTerminal<T> {
    /// `max_records` accepted records were reached.
    MaxRecords,
    /// No record was currently readable after any accepted prefix.
    NoData,
    /// The caller deferred before copying the current record.
    Deferred(T),
    /// The caller accepted the current record and requested a stop.
    AcceptedStop(T),
    /// The caller rejected the current copied record after FastQueue's
    /// post-copy overwrite check.
    Rejected(T),
}

/// Accepted-prefix outcome from a batched prefix-copy handoff.
#[derive(Debug)]
pub struct PayloadCopyBatchOutcome<T> {
    pub(super) accepted_records: usize,
    pub(super) commit: Option<PayloadCopyBatchCommit>,
    pub(super) terminal: PayloadCopyBatchTerminal<T>,
}

impl<T> PayloadCopyBatchOutcome<T> {
    /// Create an empty batch outcome with the supplied terminal.
    #[inline(always)]
    pub const fn empty(terminal: PayloadCopyBatchTerminal<T>) -> Self {
        Self {
            accepted_records: 0,
            commit: None,
            terminal,
        }
    }

    /// Number of copied records accepted by downstream metadata.
    #[inline(always)]
    pub const fn accepted_records(&self) -> usize {
        self.accepted_records
    }

    /// Accepted-prefix commit token, when at least one record was accepted.
    #[inline(always)]
    pub const fn commit(&self) -> Option<&PayloadCopyBatchCommit> {
        self.commit.as_ref()
    }

    /// Batch terminal condition.
    #[inline(always)]
    pub const fn terminal(&self) -> &PayloadCopyBatchTerminal<T> {
        &self.terminal
    }

    /// Consume the outcome without cloning caller-owned terminal values.
    #[inline(always)]
    pub fn into_parts(
        self,
    ) -> (
        usize,
        Option<PayloadCopyBatchCommit>,
        PayloadCopyBatchTerminal<T>,
    ) {
        (self.accepted_records, self.commit, self.terminal)
    }
}

/// Handler for a batched prefix-copy handoff.
///
/// FastQueue calls `copy_payload` before the post-copy overwrite check, then
/// calls `accept_copied` only after that check succeeds. This keeps the cursor
/// parked until downstream metadata has accepted a contiguous prefix.
pub trait PayloadCopyBatchHandler {
    /// Caller-owned value produced after payload bytes are copied.
    type Copied;
    /// Caller-owned terminal value used when the batch stops.
    type Terminal;
    /// Caller-owned error type.
    type Error;
    /// Whether this handler needs diagnostic phase callbacks.
    ///
    /// Production handlers leave this disabled so the copy loop can
    /// monomorphize away timing hooks. Benchmark and test handlers that
    /// override the hook methods opt in explicitly.
    const PAYLOAD_COPY_INSTRUMENTATION_ENABLED: bool = false;

    /// Route and copy the current FastQueue payload.
    fn copy_payload(
        &mut self,
        prefix: PayloadPrefix<'_>,
        copier: PayloadCopier<'_>,
    ) -> Result<PayloadCopyBatchAction<Self::Copied, Self::Terminal>, Self::Error>;

    /// Start a diagnostic instrumentation phase.
    ///
    /// FastQueue treats the returned token as opaque and passes it back to
    /// [`Self::payload_copy_instrumentation_finish`]. The default implementation
    /// is a no-op so handlers that do not opt in compile to the existing
    /// hot-path shape after monomorphization.
    #[inline(always)]
    fn payload_copy_instrumentation_start(
        &mut self,
        _phase: PayloadCopyInstrumentationPhase,
    ) -> Option<u64> {
        None
    }

    /// Whether this specific handler instance is currently collecting
    /// diagnostic instrumentation.
    ///
    /// This is only queried when [`Self::PAYLOAD_COPY_INSTRUMENTATION_ENABLED`]
    /// is true. Production handlers keep the const disabled, so this branch is
    /// eliminated for normal hot-path monomorphizations.
    #[inline(always)]
    fn payload_copy_instrumentation_active(&self) -> bool {
        true
    }

    /// Finish a diagnostic instrumentation phase.
    ///
    /// This hook is called before FastQueue acts on the phase result, including
    /// fail-closed overwrite outcomes. Implementations must not mutate
    /// FastQueue-visible state.
    #[inline(always)]
    fn payload_copy_instrumentation_finish(
        &mut self,
        _phase: PayloadCopyInstrumentationPhase,
        _started_at: Option<u64>,
    ) {
    }

    /// Accept or reject a copied payload after FastQueue proves it was not
    /// overwritten during the copy. If this returns [`PayloadCopyBatchPostCopy::Rejected`],
    /// the handler owns any downstream cleanup for the copied value.
    fn accept_copied(
        &mut self,
        copied: Self::Copied,
    ) -> Result<PayloadCopyBatchPostCopy<Self::Terminal>, Self::Error>;

    /// Abort a copied payload that FastQueue cannot safely expose to
    /// `accept_copied`, for example after a post-copy overwrite check fails.
    #[inline(always)]
    fn abort_copied(&mut self, copied: Self::Copied) {
        drop(copied);
    }
}

/// Opaque token produced by [`Consumer::try_peek_payload_prefix_for_copy`].
#[derive(Debug)]
pub struct PayloadPrefixCopyToken {
    pub(super) start: u64,
    pub(super) start_plus: u64,
    pub(super) next_offset: usize,
    pub(super) record_offset: usize,
    pub(super) payload_len: usize,
}

impl PayloadPrefixCopyToken {
    /// Full payload length for the peeked FastQueue record.
    #[inline(always)]
    pub const fn len(&self) -> usize {
        self.payload_len
    }

    /// Returns `true` when the peeked FastQueue record has an empty payload.
    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.payload_len == 0
    }
}

/// Validated copier for the current FastQueue record payload.
///
/// The copier is valid only for the duration of the read callback that receives
/// it. It never exposes a borrowed ring slice; callers can only copy selected
/// payload ranges out through the overwrite-safe copy backend.
pub struct PayloadCopier<'a> {
    pub(super) shared: &'a SharedQueue,
    pub(super) c_next: usize,
    pub(super) payload_len: usize,
    pub(super) queue_bytes: usize,
    pub(super) double_mapped: bool,
}

impl PayloadCopier<'_> {
    /// Copy the complete current payload into `out`.
    #[inline(always)]
    pub fn copy_to(&self, out: &mut [u8]) -> Result<(), ReadError> {
        if self.payload_len > out.len() {
            return Err(ReadError::OutputTooSmall {
                required: self.payload_len,
                available: out.len(),
            });
        }
        self.copy_range_to(0, &mut out[..self.payload_len])
    }

    /// Copy a selected payload range into `out`.
    #[inline(always)]
    pub fn copy_range_to(&self, source_offset: usize, out: &mut [u8]) -> Result<(), ReadError> {
        let Some(source_end) = source_offset.checked_add(out.len()) else {
            return Err(ReadError::InvalidSize);
        };
        if source_end > self.payload_len {
            return Err(ReadError::OutputTooSmall {
                required: source_end,
                available: self.payload_len,
            });
        }
        copy_payload_range_from_ring(
            self.shared,
            self.c_next,
            self.queue_bytes,
            self.double_mapped,
            source_offset,
            out,
        );
        Ok(())
    }

    /// Copy a selected payload range into `out` and observe copied source bytes
    /// in order without requiring the caller to reread `out`.
    #[inline(always)]
    pub fn copy_range_to_observing(
        &self,
        source_offset: usize,
        out: &mut [u8],
        observe: impl FnMut(&[u8]) -> Result<(), ReadError>,
    ) -> Result<(), ReadError> {
        let Some(source_end) = source_offset.checked_add(out.len()) else {
            return Err(ReadError::InvalidSize);
        };
        if source_end > self.payload_len {
            return Err(ReadError::OutputTooSmall {
                required: source_end,
                available: self.payload_len,
            });
        }
        copy_payload_range_from_ring_observing(
            self.shared,
            self.c_next,
            self.queue_bytes,
            self.double_mapped,
            source_offset,
            out,
            observe,
        )
    }

    /// Copy a caller-prevalidated, 4-byte-aligned payload range into `out` and
    /// observe copied source bytes in order without rechecking range or
    /// alignment.
    ///
    /// # Safety
    ///
    /// The caller must prove `source_offset + out.len() <= self.payload_len`
    /// without overflow and `source_offset` must be 4-byte aligned. The current
    /// record must still be protected by the enclosing FastQueue copy-token flow
    /// so the post-copy overwrite check runs before the consumer cursor is
    /// advanced.
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn copy_aligned_range_to_observing_prevalidated(
        &self,
        source_offset: usize,
        out: &mut [u8],
        observe: impl FnMut(&[u8]) -> Result<(), ReadError>,
    ) -> Result<(), ReadError> {
        copy_payload_range_from_ring_aligned_observing(
            self.shared,
            self.c_next,
            self.queue_bytes,
            self.double_mapped,
            source_offset,
            out,
            observe,
        )
    }

    /// Copy a caller-prevalidated, 4-byte-aligned payload range into `out` and
    /// fold copied bytes into `crc32c` in source order.
    ///
    /// # Safety
    ///
    /// The caller must prove `source_offset + out.len() <= self.payload_len`
    /// without overflow and `source_offset` must be 4-byte aligned. The current
    /// record must still be protected by the enclosing FastQueue copy-token flow
    /// so the post-copy overwrite check runs before the consumer cursor is
    /// advanced.
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn copy_aligned_range_to_crc32c_prevalidated(
        &self,
        source_offset: usize,
        out: &mut [u8],
        crc32c: u32,
        mut crc32c_append: impl FnMut(u32, &[u8]) -> u32,
    ) -> Result<u32, ReadError> {
        let mut next_crc = crc32c;
        copy_payload_range_from_ring_aligned_observing(
            self.shared,
            self.c_next,
            self.queue_bytes,
            self.double_mapped,
            source_offset,
            out,
            |bytes| {
                next_crc = crc32c_append(next_crc, bytes);
                Ok(())
            },
        )?;
        Ok(next_crc)
    }
}

/// Opaque commit token for a non-advancing payload copy.
///
/// The token is produced only after FastQueue validates the current record,
/// copies the caller-selected payload range, and completes the post-copy
/// overwrite check. Commit it on the same consumer immediately after the
/// downstream stage that owns the copied bytes has accepted its metadata.
#[derive(Debug)]
pub struct PayloadCopyCommit {
    pub(super) start: u64,
    pub(super) start_plus: u64,
    pub(super) next_offset: usize,
    pub(super) payload_len: usize,
}

/// Opaque commit token for a batched non-advancing payload copy.
///
/// The token covers one contiguous accepted prefix. Commit it only after every
/// copied downstream stage represented by the prefix has accepted metadata.
#[derive(Debug)]
pub struct PayloadCopyBatchCommit {
    pub(super) start: u64,
    pub(super) start_plus: u64,
    pub(super) next_offset: usize,
    pub(super) records: usize,
    pub(super) payload_bytes_total: u64,
}

impl PayloadCopyBatchCommit {
    /// Number of FastQueue records in the accepted prefix.
    #[inline(always)]
    pub const fn records(&self) -> usize {
        self.records
    }

    /// Sum of payload bytes covered by this accepted prefix.
    #[inline(always)]
    pub const fn payload_bytes_total(&self) -> u64 {
        self.payload_bytes_total
    }

    /// Returns `true` when no records are covered by the token.
    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.records == 0
    }
}

/// Statistics returned after committing a batched payload-copy token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadCopyBatchCommitStats {
    /// Number of committed FastQueue records.
    pub records: usize,
    /// Sum of committed payload bytes.
    pub payload_bytes_total: u64,
}

impl PayloadCopyCommit {
    /// Full payload length for the copied FastQueue record.
    #[inline(always)]
    pub const fn len(&self) -> usize {
        self.payload_len
    }

    /// Returns `true` when the copied FastQueue record has an empty payload.
    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.payload_len == 0
    }
}

/// Failure returned by fallible payload-copy callbacks.
#[derive(Debug)]
pub enum PayloadCopyError<E> {
    /// FastQueue detected a queue-side read error.
    FastQueue(ReadError),
    /// The copy token no longer matches the consumer cursor.
    StaleToken,
    /// The caller-owned copy target rejected the payload.
    Callback(E),
}

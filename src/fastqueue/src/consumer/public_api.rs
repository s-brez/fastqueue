use super::*;

impl Consumer {
    /// Attempts a non-blocking read into caller-provided output.
    ///
    /// Deprecated because `Ok(0)` is ambiguous between no data and a
    /// zero-length record. Use [`Consumer::try_read_status`] on new code.
    #[cfg(feature = "overwrite_permitted")]
    #[deprecated(note = "ambiguous for zero-length records; use try_read_status")]
    #[inline(always)]
    pub fn try_read(&mut self, out: &mut [u8]) -> Result<usize, ReadError> {
        match self.try_read_status_impl(out)? {
            ReadStatus::NoData => Ok(0),
            ReadStatus::Record { len } => Ok(len),
        }
    }

    /// Attempts a non-blocking read into caller-provided output (`no_overwrite` backend).
    ///
    /// Deprecated because `Ok(0)` is ambiguous between no data and a
    /// zero-length record. Use [`Consumer::try_read_status`] on new code.
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[deprecated(note = "ambiguous for zero-length records; use try_read_status")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_read(&mut self, out: &mut [u8]) -> Result<usize, ReadError> {
        match self.try_read_status_impl(out)? {
            ReadStatus::NoData => Ok(0),
            ReadStatus::Record { len } => Ok(len),
        }
    }

    /// Attempts a non-blocking read and returns explicit status.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_read_status(&mut self, out: &mut [u8]) -> Result<ReadStatus, ReadError> {
        self.try_read_status_impl(out)
    }

    /// Copy a prefix from the current record without advancing the consumer.
    ///
    /// This is intended for hot consumers that must route a record before
    /// selecting the final copy target. It performs the same record-bound checks
    /// as `try_read_status`, copies at most `out.len()` prefix bytes, and runs
    /// the post-copy overwrite check before returning `Record`.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_peek_payload_prefix(&mut self, out: &mut [u8]) -> Result<PeekStatus, ReadError> {
        self.try_peek_payload_prefix_impl(out)
    }

    /// Copy a prefix from the current record and return a token for later copy.
    ///
    /// This is for route-before-stage consumers. It avoids validating the same
    /// FastQueue record twice while preserving the post-prefix-copy and
    /// post-payload-copy overwrite checks.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_peek_payload_prefix_for_copy(
        &mut self,
        out: &mut [u8],
    ) -> Result<PeekCopyStatus, ReadError> {
        self.try_peek_payload_prefix_for_copy_impl(out)
    }

    /// Copy a previously peeked current payload through a callback without
    /// advancing. The returned token must be committed only after the downstream
    /// owner has accepted metadata for the copied bytes.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_peeked_payload_with_copier(
        &mut self,
        token: PayloadPrefixCopyToken,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<PayloadCopyCommit, ReadError> {
        self.try_copy_peeked_payload_with_copier_impl(token, copy_payload)
    }

    /// Copy a previously peeked current payload without advancing, preserving
    /// callback failures as caller-owned errors.
    ///
    /// This is intended for durable handoff code where a downstream staging
    /// failure must not be mistaken for FastQueue record corruption.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_peeked_payload_with_copier_fallible<E>(
        &mut self,
        token: PayloadPrefixCopyToken,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), E>,
    ) -> Result<PayloadCopyCommit, PayloadCopyError<E>> {
        self.try_copy_peeked_payload_with_copier_fallible_impl(token, copy_payload)
    }

    /// Copy the current payload through a validated callback-selected target.
    ///
    /// The callback receives the full payload length plus a [`PayloadCopier`].
    /// It may copy selected ranges out of the ring, but it cannot borrow ring
    /// bytes. The consumer cursor advances only after the callback succeeds and
    /// the post-copy overwrite check passes.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_read_status_with_payload_copier(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<ReadStatus, ReadError> {
        self.try_read_status_with_payload_copier_impl(copy_payload)
    }

    /// Copy the current payload through a validated callback without advancing.
    ///
    /// Returns a commit token after the selected payload bytes were copied and
    /// the post-copy overwrite check passed. The caller must commit that token
    /// after its downstream owner has accepted the copied bytes.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_payload_with_copier(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<Option<PayloadCopyCommit>, ReadError> {
        self.try_copy_payload_with_copier_impl(copy_payload)
    }

    /// Copy the current payload through a validated callback without advancing,
    /// preserving callback failures as caller-owned errors.
    ///
    /// This is for durable handoff code that routes from a prefix peek, prepares
    /// its downstream staging span, then revalidates the still-current record
    /// immediately before copying into downstream-owned memory.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_payload_with_copier_fallible<E>(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), E>,
    ) -> Result<Option<PayloadCopyCommit>, PayloadCopyError<E>> {
        self.try_copy_payload_with_copier_fallible_impl(copy_payload)
    }

    /// Copy a prefix from the current record, expose that prefix to caller
    /// routing logic, and optionally copy the same record without advancing.
    ///
    /// This carries validated record facts across a route-before-stage boundary
    /// without returning a reusable copy token to the caller. FastQueue still
    /// checks overwrite after the prefix copy, and checks again after the
    /// payload copy before producing a commit token.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_payload_with_prefix_copier_fallible<T, E>(
        &mut self,
        prefix_out: &mut [u8],
        copy_payload: impl FnOnce(
            PayloadPrefix<'_>,
            PayloadCopier<'_>,
        ) -> Result<PayloadCopyAction<T>, E>,
    ) -> Result<Option<PayloadCopyOutcome<T>>, PayloadCopyError<E>> {
        self.try_copy_payload_with_prefix_copier_fallible_impl(prefix_out, copy_payload)
    }

    /// Copy a prefix from the current record through a handler that can roll
    /// back copied downstream state if the post-copy overwrite check fails.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_payload_with_prefix_handler_fallible<H>(
        &mut self,
        prefix_out: &mut [u8],
        handler: &mut H,
    ) -> Result<Option<PayloadCopyOutcome<H::Copied>>, PayloadCopyError<H::Error>>
    where
        H: PayloadCopyHandler,
    {
        self.try_copy_payload_with_prefix_handler_fallible_impl(prefix_out, handler)
    }

    /// Copy up to `max_records` readable payloads through a prefix-aware batch
    /// handler without advancing.
    ///
    /// The handler routes and copies each record, FastQueue performs the
    /// post-copy overwrite check for that record, and the handler then accepts
    /// or rejects downstream metadata. The returned commit token covers only
    /// the contiguous accepted prefix, allowing callers to advance the cursor
    /// once after several downstream stages have accepted metadata.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_copy_payload_batch_with_prefix_copier_fallible<H>(
        &mut self,
        prefix_out: &mut [u8],
        max_records: usize,
        handler: &mut H,
    ) -> Result<PayloadCopyBatchOutcome<H::Terminal>, PayloadCopyError<H::Error>>
    where
        H: PayloadCopyBatchHandler,
    {
        self.try_copy_payload_batch_with_prefix_copier_fallible_impl(
            prefix_out,
            max_records,
            handler,
        )
    }

    /// Advance the consumer for a previously copied payload.
    ///
    /// This is intentionally infallible for lossless handoff code: once the
    /// downstream owner has committed its metadata, FastQueue cursor advancement
    /// must not introduce a second failure point.
    #[inline(always)]
    pub fn commit_payload_copy(&mut self, commit: PayloadCopyCommit) -> usize {
        debug_assert_eq!(self.c_local, commit.start);
        self.c_local = commit.start_plus;
        self.c_next = commit.next_offset;
        commit.payload_len
    }

    /// Advance the consumer for a previously accepted batched payload prefix.
    ///
    /// This preserves the same commit invariant as [`Self::commit_payload_copy`], but
    /// moves the cursor once to the last accepted record in the batch.
    #[inline(always)]
    pub fn commit_payload_copy_batch(
        &mut self,
        commit: PayloadCopyBatchCommit,
    ) -> PayloadCopyBatchCommitStats {
        debug_assert_eq!(self.c_local, commit.start);
        self.c_local = commit.start_plus;
        self.c_next = commit.next_offset;
        PayloadCopyBatchCommitStats {
            records: commit.records,
            payload_bytes_total: commit.payload_bytes_total,
        }
    }

    /// Attempts a non-blocking read and advances the consumer cursor without
    /// copying payload bytes.
    ///
    /// This preserves the same overwrite, invalid-size, stride, and after-copy
    /// overflow checks as `try_read_status`. It is intended for diagnostics that
    /// need to isolate polling/header/cursor cost from payload-copy cost, not
    /// for durable capture semantics.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn try_skip_status(&mut self) -> Result<ReadStatus, ReadError> {
        self.try_skip_status_impl()
    }

    /// Attempts a non-blocking read and returns explicit status (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_read_status(&mut self, out: &mut [u8]) -> Result<ReadStatus, ReadError> {
        self.try_read_status_impl(out)
    }

    /// Copy a prefix from the current record without advancing the consumer
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_peek_payload_prefix(
        &mut self,
        out: &mut [u8],
    ) -> Result<PeekStatus, ReadError> {
        self.try_peek_payload_prefix_impl(out)
    }

    /// Copy a prefix from the current record and return a token for later copy
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_peek_payload_prefix_for_copy(
        &mut self,
        out: &mut [u8],
    ) -> Result<PeekCopyStatus, ReadError> {
        self.try_peek_payload_prefix_for_copy_impl(out)
    }

    /// Copy a previously peeked current payload through a callback without
    /// advancing (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_copy_peeked_payload_with_copier(
        &mut self,
        token: PayloadPrefixCopyToken,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<PayloadCopyCommit, ReadError> {
        self.try_copy_peeked_payload_with_copier_impl(token, copy_payload)
    }

    /// Copy a previously peeked current payload without advancing, preserving
    /// callback failures as caller-owned errors (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_copy_peeked_payload_with_copier_fallible<E>(
        &mut self,
        token: PayloadPrefixCopyToken,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), E>,
    ) -> Result<PayloadCopyCommit, PayloadCopyError<E>> {
        self.try_copy_peeked_payload_with_copier_fallible_impl(token, copy_payload)
    }

    /// Copy the current payload through a validated callback-selected target
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_read_status_with_payload_copier(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<ReadStatus, ReadError> {
        self.try_read_status_with_payload_copier_impl(copy_payload)
    }

    /// Copy the current payload through a validated callback without advancing
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_copy_payload_with_copier(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<Option<PayloadCopyCommit>, ReadError> {
        self.try_copy_payload_with_copier_impl(copy_payload)
    }

    /// Copy the current payload through a validated callback without advancing,
    /// preserving callback failures as caller-owned errors (`no_overwrite`
    /// backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_copy_payload_with_copier_fallible<E>(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), E>,
    ) -> Result<Option<PayloadCopyCommit>, PayloadCopyError<E>> {
        self.try_copy_payload_with_copier_fallible_impl(copy_payload)
    }

    /// Copy a prefix from the current record, expose that prefix to caller
    /// routing logic, and optionally copy the same record without advancing
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_copy_payload_with_prefix_copier_fallible<T, E>(
        &mut self,
        prefix_out: &mut [u8],
        copy_payload: impl FnOnce(
            PayloadPrefix<'_>,
            PayloadCopier<'_>,
        ) -> Result<PayloadCopyAction<T>, E>,
    ) -> Result<Option<PayloadCopyOutcome<T>>, PayloadCopyError<E>> {
        self.try_copy_payload_with_prefix_copier_fallible_impl(prefix_out, copy_payload)
    }

    /// Copy up to `max_records` readable payloads through a prefix-aware batch
    /// handler without advancing (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_copy_payload_batch_with_prefix_copier_fallible<H>(
        &mut self,
        prefix_out: &mut [u8],
        max_records: usize,
        handler: &mut H,
    ) -> Result<PayloadCopyBatchOutcome<H::Terminal>, PayloadCopyError<H::Error>>
    where
        H: PayloadCopyBatchHandler,
    {
        self.try_copy_payload_batch_with_prefix_copier_fallible_impl(
            prefix_out,
            max_records,
            handler,
        )
    }

    /// Attempts a non-blocking read and advances the consumer cursor without
    /// copying payload bytes (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn try_skip_status(&mut self) -> Result<ReadStatus, ReadError> {
        self.try_skip_status_impl()
    }
}

use super::*;

#[inline(always)]
fn payload_copy_handler_instrumentation_start<H>(
    handler: &mut H,
    phase: PayloadCopyInstrumentationPhase,
) -> Option<u64>
where
    H: PayloadCopyHandler,
{
    if H::PAYLOAD_COPY_INSTRUMENTATION_ENABLED && handler.payload_copy_instrumentation_active() {
        handler.payload_copy_instrumentation_start(phase)
    } else {
        None
    }
}

#[inline(always)]
fn payload_copy_handler_instrumentation_finish<H>(
    handler: &mut H,
    phase: PayloadCopyInstrumentationPhase,
    started_at: Option<u64>,
) where
    H: PayloadCopyHandler,
{
    if H::PAYLOAD_COPY_INSTRUMENTATION_ENABLED && handler.payload_copy_instrumentation_active() {
        handler.payload_copy_instrumentation_finish(phase, started_at);
    }
}

#[inline(always)]
fn payload_copy_batch_handler_instrumentation_start<H>(
    handler: &mut H,
    phase: PayloadCopyInstrumentationPhase,
) -> Option<u64>
where
    H: PayloadCopyBatchHandler,
{
    if H::PAYLOAD_COPY_INSTRUMENTATION_ENABLED && handler.payload_copy_instrumentation_active() {
        handler.payload_copy_instrumentation_start(phase)
    } else {
        None
    }
}

#[inline(always)]
fn payload_copy_batch_handler_instrumentation_finish<H>(
    handler: &mut H,
    phase: PayloadCopyInstrumentationPhase,
    started_at: Option<u64>,
) where
    H: PayloadCopyBatchHandler,
{
    if H::PAYLOAD_COPY_INSTRUMENTATION_ENABLED && handler.payload_copy_instrumentation_active() {
        handler.payload_copy_instrumentation_finish(phase, started_at);
    }
}

impl Consumer {
    #[inline(always)]
    pub(super) fn try_read_status_with_payload_copier_impl(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<ReadStatus, ReadError> {
        let Some(commit) = self.try_copy_payload_with_copier_impl(copy_payload)? else {
            return Ok(ReadStatus::NoData);
        };
        let len = self.commit_payload_copy(commit);
        Ok(ReadStatus::Record { len })
    }

    #[inline(always)]
    pub(super) fn try_copy_payload_with_copier_impl(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<Option<PayloadCopyCommit>, ReadError> {
        let Some(record) = self.validate_current_record()? else {
            return Ok(None);
        };
        let copier = PayloadCopier {
            shared: self.shared.as_ref(),
            c_next: self.c_next,
            payload_len: record.payload_len,
            queue_bytes: self.queue_bytes,
            double_mapped: self.double_mapped,
        };
        if let Err(error) = copy_payload(record.payload_len, copier) {
            return match error {
                ReadError::InvalidSize => Err(self.invalid_size_cold()),
                other => Err(other),
            };
        }

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(record.start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(record.start, true));
        }

        Ok(Some(PayloadCopyCommit {
            start: record.start,
            start_plus: record.start_plus,
            next_offset: self.shared.advance_offset(self.c_next, record.stride),
            payload_len: record.payload_len,
        }))
    }

    #[inline(always)]
    pub(super) fn try_copy_payload_with_copier_fallible_impl<E>(
        &mut self,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), E>,
    ) -> Result<Option<PayloadCopyCommit>, PayloadCopyError<E>> {
        let Some(record) = self
            .validate_current_record()
            .map_err(PayloadCopyError::FastQueue)?
        else {
            return Ok(None);
        };
        let copier = PayloadCopier {
            shared: self.shared.as_ref(),
            c_next: self.c_next,
            payload_len: record.payload_len,
            queue_bytes: self.queue_bytes,
            double_mapped: self.double_mapped,
        };
        if let Err(error) = copy_payload(record.payload_len, copier) {
            return Err(PayloadCopyError::Callback(error));
        }

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(record.start) > self.queue_bytes_u64 {
            return Err(PayloadCopyError::FastQueue(
                self.overflow_cold(record.start, true),
            ));
        }

        Ok(Some(PayloadCopyCommit {
            start: record.start,
            start_plus: record.start_plus,
            next_offset: self.shared.advance_offset(self.c_next, record.stride),
            payload_len: record.payload_len,
        }))
    }

    #[inline(always)]
    pub(super) fn try_copy_payload_with_prefix_copier_fallible_impl<T, E>(
        &mut self,
        prefix_out: &mut [u8],
        copy_payload: impl FnOnce(
            PayloadPrefix<'_>,
            PayloadCopier<'_>,
        ) -> Result<PayloadCopyAction<T>, E>,
    ) -> Result<Option<PayloadCopyOutcome<T>>, PayloadCopyError<E>> {
        let Some(record) = self
            .validate_current_record()
            .map_err(PayloadCopyError::FastQueue)?
        else {
            return Ok(None);
        };
        let copied = prefix_out.len().min(record.payload_len);
        if copied != 0 {
            copy_payload_range_from_ring(
                self.shared.as_ref(),
                self.c_next,
                self.queue_bytes,
                self.double_mapped,
                0,
                &mut prefix_out[..copied],
            );
        }

        compiler_fence(Ordering::SeqCst);
        let w_after_prefix = self.shared.write_counter().load(Ordering::Relaxed);
        if w_after_prefix.wrapping_sub(record.start) > self.queue_bytes_u64 {
            return Err(PayloadCopyError::FastQueue(
                self.overflow_cold(record.start, true),
            ));
        }

        let prefix = PayloadPrefix {
            bytes: &prefix_out[..copied],
            payload_len: record.payload_len,
            copied,
            end_cursor: record.start_plus,
        };
        let copier = PayloadCopier {
            shared: self.shared.as_ref(),
            c_next: self.c_next,
            payload_len: record.payload_len,
            queue_bytes: self.queue_bytes,
            double_mapped: self.double_mapped,
        };
        let action = copy_payload(prefix, copier).map_err(PayloadCopyError::Callback)?;
        match action {
            PayloadCopyAction::Deferred(value) => Ok(Some(PayloadCopyOutcome::Deferred(value))),
            PayloadCopyAction::Copied(value) => {
                compiler_fence(Ordering::SeqCst);
                let w_after_copy = self.shared.write_counter().load(Ordering::Relaxed);
                if w_after_copy.wrapping_sub(record.start) > self.queue_bytes_u64 {
                    return Err(PayloadCopyError::FastQueue(
                        self.overflow_cold(record.start, true),
                    ));
                }
                Ok(Some(PayloadCopyOutcome::Copied {
                    value,
                    commit: PayloadCopyCommit {
                        start: record.start,
                        start_plus: record.start_plus,
                        next_offset: self.shared.advance_offset(self.c_next, record.stride),
                        payload_len: record.payload_len,
                    },
                }))
            }
        }
    }

    #[inline(always)]
    pub(super) fn try_copy_payload_with_prefix_handler_fallible_impl<H>(
        &mut self,
        prefix_out: &mut [u8],
        handler: &mut H,
    ) -> Result<Option<PayloadCopyOutcome<H::Copied>>, PayloadCopyError<H::Error>>
    where
        H: PayloadCopyHandler,
    {
        let validate_started = payload_copy_handler_instrumentation_start(
            handler,
            PayloadCopyInstrumentationPhase::RecordValidate,
        );
        let record_result = self.validate_current_record();
        payload_copy_handler_instrumentation_finish(
            handler,
            PayloadCopyInstrumentationPhase::RecordValidate,
            validate_started,
        );
        let Some(record) = record_result.map_err(PayloadCopyError::FastQueue)? else {
            return Ok(None);
        };
        let copied = prefix_out.len().min(record.payload_len);
        let prefix_started = payload_copy_handler_instrumentation_start(
            handler,
            PayloadCopyInstrumentationPhase::PrefixCopyCheck,
        );
        if copied != 0 {
            copy_payload_range_from_ring(
                self.shared.as_ref(),
                self.c_next,
                self.queue_bytes,
                self.double_mapped,
                0,
                &mut prefix_out[..copied],
            );
        }

        compiler_fence(Ordering::SeqCst);
        let w_after_prefix = self.shared.write_counter().load(Ordering::Relaxed);
        let prefix_overwritten = w_after_prefix.wrapping_sub(record.start) > self.queue_bytes_u64;
        payload_copy_handler_instrumentation_finish(
            handler,
            PayloadCopyInstrumentationPhase::PrefixCopyCheck,
            prefix_started,
        );
        if prefix_overwritten {
            return Err(PayloadCopyError::FastQueue(
                self.overflow_cold(record.start, true),
            ));
        }

        let prefix = PayloadPrefix {
            bytes: &prefix_out[..copied],
            payload_len: record.payload_len,
            copied,
            end_cursor: record.start_plus,
        };
        let copier = PayloadCopier {
            shared: self.shared.as_ref(),
            c_next: self.c_next,
            payload_len: record.payload_len,
            queue_bytes: self.queue_bytes,
            double_mapped: self.double_mapped,
        };
        let callback_started = payload_copy_handler_instrumentation_start(
            handler,
            PayloadCopyInstrumentationPhase::PayloadCallbackDispatch,
        );
        let action_result = handler.copy_payload(prefix, copier);
        payload_copy_handler_instrumentation_finish(
            handler,
            PayloadCopyInstrumentationPhase::PayloadCallbackDispatch,
            callback_started,
        );
        let action = action_result.map_err(PayloadCopyError::Callback)?;
        match action {
            PayloadCopyAction::Deferred(value) => Ok(Some(PayloadCopyOutcome::Deferred(value))),
            PayloadCopyAction::Copied(value) => {
                let post_copy_started = payload_copy_handler_instrumentation_start(
                    handler,
                    PayloadCopyInstrumentationPhase::PostCopyCheck,
                );
                compiler_fence(Ordering::SeqCst);
                let w_after_copy = self.shared.write_counter().load(Ordering::Relaxed);
                let copy_overwritten =
                    w_after_copy.wrapping_sub(record.start) > self.queue_bytes_u64;
                payload_copy_handler_instrumentation_finish(
                    handler,
                    PayloadCopyInstrumentationPhase::PostCopyCheck,
                    post_copy_started,
                );
                if copy_overwritten {
                    handler.abort_copied(value);
                    return Err(PayloadCopyError::FastQueue(
                        self.overflow_cold(record.start, true),
                    ));
                }
                let commit_started = payload_copy_handler_instrumentation_start(
                    handler,
                    PayloadCopyInstrumentationPhase::CommitTokenBuild,
                );
                let commit = PayloadCopyCommit {
                    start: record.start,
                    start_plus: record.start_plus,
                    next_offset: self.shared.advance_offset(self.c_next, record.stride),
                    payload_len: record.payload_len,
                };
                payload_copy_handler_instrumentation_finish(
                    handler,
                    PayloadCopyInstrumentationPhase::CommitTokenBuild,
                    commit_started,
                );
                Ok(Some(PayloadCopyOutcome::Copied { value, commit }))
            }
        }
    }

    #[inline(always)]
    pub(super) fn try_copy_payload_batch_with_prefix_copier_fallible_impl<H>(
        &mut self,
        prefix_out: &mut [u8],
        max_records: usize,
        handler: &mut H,
    ) -> Result<PayloadCopyBatchOutcome<H::Terminal>, PayloadCopyError<H::Error>>
    where
        H: PayloadCopyBatchHandler,
    {
        let batch_driver_started = payload_copy_batch_handler_instrumentation_start(
            handler,
            PayloadCopyInstrumentationPhase::BatchDriver,
        );
        let max_records = max_records.max(1);
        let batch_start = self.c_local;
        let mut scan_local = batch_start;
        let mut scan_next = self.c_next;
        let mut cached_read = self.c_cached_read;
        let mut accepted_records = 0usize;
        let mut payload_bytes_total = 0u64;
        let mut commit = None;

        for _ in 0..max_records {
            let validate_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::RecordValidate,
            );
            let record_result = self.validate_record_at(scan_local, scan_next, &mut cached_read);
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::RecordValidate,
                validate_started,
            );
            let record = match record_result {
                Ok(Some(record)) => record,
                Ok(None) => {
                    self.c_cached_read = cached_read;
                    let outcome = PayloadCopyBatchOutcome {
                        accepted_records,
                        commit,
                        terminal: PayloadCopyBatchTerminal::NoData,
                    };
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchDriver,
                        batch_driver_started,
                    );
                    return Ok(outcome);
                }
                Err(error) => {
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchDriver,
                        batch_driver_started,
                    );
                    return Err(PayloadCopyError::FastQueue(error));
                }
            };
            debug_assert_eq!(record.start, scan_local);

            let copied = prefix_out.len().min(record.payload_len);
            let prefix_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::PrefixCopyCheck,
            );
            if copied != 0 {
                copy_payload_range_from_ring(
                    self.shared.as_ref(),
                    scan_next,
                    self.queue_bytes,
                    self.double_mapped,
                    0,
                    &mut prefix_out[..copied],
                );
            }

            compiler_fence(Ordering::SeqCst);
            let w_after_prefix = self.shared.write_counter().load(Ordering::Relaxed);
            let prefix_overwritten =
                w_after_prefix.wrapping_sub(record.start) > self.queue_bytes_u64;
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::PrefixCopyCheck,
                prefix_started,
            );
            if prefix_overwritten {
                payload_copy_batch_handler_instrumentation_finish(
                    handler,
                    PayloadCopyInstrumentationPhase::BatchDriver,
                    batch_driver_started,
                );
                return Err(PayloadCopyError::FastQueue(
                    self.overflow_cold(record.start, true),
                ));
            }

            let bookkeeping_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::BatchBookkeeping,
            );
            let prefix = PayloadPrefix {
                bytes: &prefix_out[..copied],
                payload_len: record.payload_len,
                copied,
                end_cursor: record.start_plus,
            };
            let copier = PayloadCopier {
                shared: self.shared.as_ref(),
                c_next: scan_next,
                payload_len: record.payload_len,
                queue_bytes: self.queue_bytes,
                double_mapped: self.double_mapped,
            };
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::BatchBookkeeping,
                bookkeeping_started,
            );
            let callback_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::PayloadCallbackDispatch,
            );
            let action_result = handler.copy_payload(prefix, copier);
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::PayloadCallbackDispatch,
                callback_started,
            );
            let action = match action_result {
                Ok(action) => action,
                Err(error) => {
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchDriver,
                        batch_driver_started,
                    );
                    return Err(PayloadCopyError::Callback(error));
                }
            };
            let bookkeeping_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::BatchBookkeeping,
            );
            let copied_value = match action {
                PayloadCopyBatchAction::Deferred(value) => {
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchBookkeeping,
                        bookkeeping_started,
                    );
                    self.c_cached_read = cached_read;
                    let outcome = PayloadCopyBatchOutcome {
                        accepted_records,
                        commit,
                        terminal: PayloadCopyBatchTerminal::Deferred(value),
                    };
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchDriver,
                        batch_driver_started,
                    );
                    return Ok(outcome);
                }
                PayloadCopyBatchAction::Copied(value) => value,
            };
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::BatchBookkeeping,
                bookkeeping_started,
            );

            let post_copy_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::PostCopyCheck,
            );
            compiler_fence(Ordering::SeqCst);
            let w_after_copy = self.shared.write_counter().load(Ordering::Relaxed);
            let copy_overwritten = w_after_copy.wrapping_sub(record.start) > self.queue_bytes_u64;
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::PostCopyCheck,
                post_copy_started,
            );
            if copy_overwritten {
                handler.abort_copied(copied_value);
                payload_copy_batch_handler_instrumentation_finish(
                    handler,
                    PayloadCopyInstrumentationPhase::BatchDriver,
                    batch_driver_started,
                );
                return Err(PayloadCopyError::FastQueue(
                    self.overflow_cold(record.start, true),
                ));
            }

            let post_copy = match handler.accept_copied(copied_value) {
                Ok(post_copy) => post_copy,
                Err(error) => {
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchDriver,
                        batch_driver_started,
                    );
                    return Err(PayloadCopyError::Callback(error));
                }
            };
            let bookkeeping_started = payload_copy_batch_handler_instrumentation_start(
                handler,
                PayloadCopyInstrumentationPhase::BatchBookkeeping,
            );
            let next_offset = self.shared.advance_offset(scan_next, record.stride);
            match post_copy {
                PayloadCopyBatchPostCopy::Accepted | PayloadCopyBatchPostCopy::AcceptedStop(_) => {
                    accepted_records = accepted_records.saturating_add(1);
                    payload_bytes_total =
                        payload_bytes_total.saturating_add(record.payload_len as u64);
                    commit = Some(PayloadCopyBatchCommit {
                        start: batch_start,
                        start_plus: record.start_plus,
                        next_offset,
                        records: accepted_records,
                        payload_bytes_total,
                    });
                    scan_local = record.start_plus;
                    scan_next = next_offset;
                    if let PayloadCopyBatchPostCopy::AcceptedStop(value) = post_copy {
                        payload_copy_batch_handler_instrumentation_finish(
                            handler,
                            PayloadCopyInstrumentationPhase::BatchBookkeeping,
                            bookkeeping_started,
                        );
                        self.c_cached_read = cached_read;
                        let outcome = PayloadCopyBatchOutcome {
                            accepted_records,
                            commit,
                            terminal: PayloadCopyBatchTerminal::AcceptedStop(value),
                        };
                        payload_copy_batch_handler_instrumentation_finish(
                            handler,
                            PayloadCopyInstrumentationPhase::BatchDriver,
                            batch_driver_started,
                        );
                        return Ok(outcome);
                    }
                }
                PayloadCopyBatchPostCopy::Rejected(value) => {
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchBookkeeping,
                        bookkeeping_started,
                    );
                    self.c_cached_read = cached_read;
                    let outcome = PayloadCopyBatchOutcome {
                        accepted_records,
                        commit,
                        terminal: PayloadCopyBatchTerminal::Rejected(value),
                    };
                    payload_copy_batch_handler_instrumentation_finish(
                        handler,
                        PayloadCopyInstrumentationPhase::BatchDriver,
                        batch_driver_started,
                    );
                    return Ok(outcome);
                }
            }
            payload_copy_batch_handler_instrumentation_finish(
                handler,
                PayloadCopyInstrumentationPhase::BatchBookkeeping,
                bookkeeping_started,
            );
        }

        self.c_cached_read = cached_read;
        let outcome = PayloadCopyBatchOutcome {
            accepted_records,
            commit,
            terminal: PayloadCopyBatchTerminal::MaxRecords,
        };
        payload_copy_batch_handler_instrumentation_finish(
            handler,
            PayloadCopyInstrumentationPhase::BatchDriver,
            batch_driver_started,
        );
        Ok(outcome)
    }

    #[inline(always)]
    pub(super) fn try_copy_peeked_payload_with_copier_impl(
        &mut self,
        token: PayloadPrefixCopyToken,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), ReadError>,
    ) -> Result<PayloadCopyCommit, ReadError> {
        if token.start != self.c_local || token.record_offset != self.c_next {
            return Err(ReadError::InvalidSize);
        }
        let copier = PayloadCopier {
            shared: self.shared.as_ref(),
            c_next: token.record_offset,
            payload_len: token.payload_len,
            queue_bytes: self.queue_bytes,
            double_mapped: self.double_mapped,
        };
        if let Err(error) = copy_payload(token.payload_len, copier) {
            return match error {
                ReadError::InvalidSize => Err(self.invalid_size_cold()),
                other => Err(other),
            };
        }

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(token.start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(token.start, true));
        }

        Ok(PayloadCopyCommit {
            start: token.start,
            start_plus: token.start_plus,
            next_offset: token.next_offset,
            payload_len: token.payload_len,
        })
    }

    #[inline(always)]
    pub(super) fn try_copy_peeked_payload_with_copier_fallible_impl<E>(
        &mut self,
        token: PayloadPrefixCopyToken,
        copy_payload: impl FnOnce(usize, PayloadCopier<'_>) -> Result<(), E>,
    ) -> Result<PayloadCopyCommit, PayloadCopyError<E>> {
        if token.start != self.c_local || token.record_offset != self.c_next {
            return Err(PayloadCopyError::StaleToken);
        }
        let copier = PayloadCopier {
            shared: self.shared.as_ref(),
            c_next: token.record_offset,
            payload_len: token.payload_len,
            queue_bytes: self.queue_bytes,
            double_mapped: self.double_mapped,
        };
        if let Err(error) = copy_payload(token.payload_len, copier) {
            return Err(PayloadCopyError::Callback(error));
        }

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(token.start) > self.queue_bytes_u64 {
            return Err(PayloadCopyError::FastQueue(
                self.overflow_cold(token.start, true),
            ));
        }

        Ok(PayloadCopyCommit {
            start: token.start,
            start_plus: token.start_plus,
            next_offset: token.next_offset,
            payload_len: token.payload_len,
        })
    }
}

use super::*;

impl Consumer {
    #[inline(always)]
    pub(super) fn try_read_status_impl(&mut self, out: &mut [u8]) -> Result<ReadStatus, ReadError> {
        if self.c_local == self.c_cached_read {
            self.c_cached_read = self.shared.read_counter().load(Ordering::Acquire);
        }
        if self.c_local == self.c_cached_read {
            return Ok(ReadStatus::NoData);
        }

        let committed = self.c_cached_read;
        let start = self.c_local;

        if committed.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, false));
        }
        if (self.c_next & 0x3) != 0 {
            return Err(self.invalid_size_cold());
        }

        let payload_len = record::load_record_payload_len(
            self.shared.buffer_base_ptr() as *const u8,
            self.c_next,
        ) as usize;

        let w = self.shared.write_counter().load(Ordering::Relaxed);
        if w.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, false));
        }

        if payload_len > self.max_payload_bytes {
            return Err(self.invalid_size_cold());
        }

        let stride = match record_stride(payload_len, self.block_alignment) {
            Some(v) => v,
            None => return Err(self.invalid_size_cold()),
        };
        if stride > self.queue_bytes {
            return Err(self.invalid_size_cold());
        }

        let start_plus = match start.checked_add(stride as u64) {
            Some(v) => v,
            None => return Err(self.invalid_size_cold()),
        };
        if start_plus > committed {
            return Err(self.invalid_size_cold());
        }

        if payload_len > out.len() {
            return Err(ReadError::OutputTooSmall {
                required: payload_len,
                available: out.len(),
            });
        }

        if self.double_mapped {
            atomic_copy::copy_from_ring(
                out.as_mut_ptr(),
                self.shared
                    .ptr_for_contiguous_offset(self.c_next + HEADER_BYTES),
                payload_len,
            );
        } else {
            let segments = record::payload_segments(self.c_next, payload_len, self.queue_bytes);
            if segments.first.1 != 0 {
                atomic_copy::copy_from_ring(
                    out.as_mut_ptr(),
                    self.shared.ptr_for_offset(segments.first.0),
                    segments.first.1,
                );
            }
            if let Some((off, len)) = segments.second {
                atomic_copy::copy_from_ring(
                    out[segments.first.1..].as_mut_ptr(),
                    self.shared.ptr_for_offset(off),
                    len,
                );
            }
        }

        self.c_local = start_plus;
        self.c_next = self.shared.advance_offset(self.c_next, stride);

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, true));
        }

        Ok(ReadStatus::Record { len: payload_len })
    }

    #[inline(always)]
    pub(super) fn try_skip_status_impl(&mut self) -> Result<ReadStatus, ReadError> {
        if self.c_local == self.c_cached_read {
            self.c_cached_read = self.shared.read_counter().load(Ordering::Acquire);
        }
        if self.c_local == self.c_cached_read {
            return Ok(ReadStatus::NoData);
        }

        let committed = self.c_cached_read;
        let start = self.c_local;

        if committed.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, false));
        }
        if (self.c_next & 0x3) != 0 {
            return Err(self.invalid_size_cold());
        }

        let payload_len = record::load_record_payload_len(
            self.shared.buffer_base_ptr() as *const u8,
            self.c_next,
        ) as usize;

        let w = self.shared.write_counter().load(Ordering::Relaxed);
        if w.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, false));
        }

        if payload_len > self.max_payload_bytes {
            return Err(self.invalid_size_cold());
        }

        let stride = match record_stride(payload_len, self.block_alignment) {
            Some(v) => v,
            None => return Err(self.invalid_size_cold()),
        };
        if stride > self.queue_bytes {
            return Err(self.invalid_size_cold());
        }

        let start_plus = match start.checked_add(stride as u64) {
            Some(v) => v,
            None => return Err(self.invalid_size_cold()),
        };
        if start_plus > committed {
            return Err(self.invalid_size_cold());
        }

        self.c_local = start_plus;
        self.c_next = self.shared.advance_offset(self.c_next, stride);

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, true));
        }

        Ok(ReadStatus::Record { len: payload_len })
    }

    #[inline(always)]
    pub(super) fn validate_current_record(&mut self) -> Result<Option<ReadableRecord>, ReadError> {
        let mut cached_read = self.c_cached_read;
        let result = self.validate_record_at(self.c_local, self.c_next, &mut cached_read);
        self.c_cached_read = cached_read;
        result
    }

    #[inline(always)]
    pub(super) fn validate_record_at(
        &mut self,
        start: u64,
        record_offset: usize,
        cached_read: &mut u64,
    ) -> Result<Option<ReadableRecord>, ReadError> {
        if start == *cached_read {
            *cached_read = self.shared.read_counter().load(Ordering::Acquire);
        }
        if start == *cached_read {
            return Ok(None);
        }

        let committed = *cached_read;

        if committed.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, false));
        }
        if (record_offset & 0x3) != 0 {
            return Err(self.invalid_size_at_cold(start));
        }

        let payload_len = record::load_record_payload_len(
            self.shared.buffer_base_ptr() as *const u8,
            record_offset,
        ) as usize;

        let w = self.shared.write_counter().load(Ordering::Relaxed);
        if w.wrapping_sub(start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(start, false));
        }

        if payload_len > self.max_payload_bytes {
            return Err(self.invalid_size_at_cold(start));
        }

        let stride = match record_stride(payload_len, self.block_alignment) {
            Some(v) => v,
            None => return Err(self.invalid_size_at_cold(start)),
        };
        if stride > self.queue_bytes {
            return Err(self.invalid_size_at_cold(start));
        }

        let start_plus = match start.checked_add(stride as u64) {
            Some(v) => v,
            None => return Err(self.invalid_size_at_cold(start)),
        };
        if start_plus > committed {
            return Err(self.invalid_size_at_cold(start));
        }

        Ok(Some(ReadableRecord {
            start,
            start_plus,
            stride,
            payload_len,
        }))
    }

    #[inline(always)]
    pub(super) fn try_peek_payload_prefix_impl(
        &mut self,
        out: &mut [u8],
    ) -> Result<PeekStatus, ReadError> {
        let Some(record) = self.validate_current_record()? else {
            return Ok(PeekStatus::NoData);
        };
        let copied = out.len().min(record.payload_len);
        if copied != 0 {
            copy_payload_range_from_ring(
                self.shared.as_ref(),
                self.c_next,
                self.queue_bytes,
                self.double_mapped,
                0,
                &mut out[..copied],
            );
        }

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(record.start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(record.start, true));
        }

        Ok(PeekStatus::Record {
            len: record.payload_len,
            copied,
            end_cursor: record.start_plus,
        })
    }

    #[inline(always)]
    pub(super) fn try_peek_payload_prefix_for_copy_impl(
        &mut self,
        out: &mut [u8],
    ) -> Result<PeekCopyStatus, ReadError> {
        let Some(record) = self.validate_current_record()? else {
            return Ok(PeekCopyStatus::NoData);
        };
        let copied = out.len().min(record.payload_len);
        if copied != 0 {
            copy_payload_range_from_ring(
                self.shared.as_ref(),
                self.c_next,
                self.queue_bytes,
                self.double_mapped,
                0,
                &mut out[..copied],
            );
        }

        compiler_fence(Ordering::SeqCst);
        let w2 = self.shared.write_counter().load(Ordering::Relaxed);
        if w2.wrapping_sub(record.start) > self.queue_bytes_u64 {
            return Err(self.overflow_cold(record.start, true));
        }

        Ok(PeekCopyStatus::Record {
            len: record.payload_len,
            copied,
            end_cursor: record.start_plus,
            copy_token: PayloadPrefixCopyToken {
                start: record.start,
                start_plus: record.start_plus,
                next_offset: self.shared.advance_offset(self.c_next, record.stride),
                record_offset: self.c_next,
                payload_len: record.payload_len,
            },
        })
    }
}

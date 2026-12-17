//! Producer endpoint.

use std::cell::UnsafeCell;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[cfg(feature = "no_overwrite")]
use core::slice;

use crate::abi::{record_stride, HEADER_BYTES};
use crate::atomic_copy;
use crate::error::{SharedProducerWriteError, WriteError};
use crate::queue::SharedQueue;
use crate::record;

/// Zero-copy reservation for `no_overwrite` mode.
#[cfg(feature = "no_overwrite")]
pub struct Reservation {
    record_offset: usize,
    payload_len: usize,
    stride: usize,
    end: u64,
}

#[cfg(feature = "no_overwrite")]
impl Reservation {
    /// Reserved payload length.
    pub fn payload_len(&self) -> usize {
        self.payload_len
    }

    /// Reserved aligned stride in bytes.
    pub fn stride(&self) -> usize {
        self.stride
    }
}

/// Single producer endpoint.
pub struct Producer {
    shared: Arc<SharedQueue>,
    p_local: u64,
    p_next: usize,
    p_cached_write: u64,
    p_write_floor: u64,
    queue_bytes: usize,
    queue_bytes_u64: u64,
    block_alignment: usize,
    write_block_bytes: usize,
    max_payload_bytes: usize,
    double_mapped: bool,
}

/// Safe shared owner for the single FastQueue producer endpoint.
///
/// `Producer` itself stays mutable and single-owner. This wrapper exists for
/// feed handlers that receive a `Clone + Sync` sink yet must publish directly
/// into one producer without routing through another queue.
///
/// This wrapper is not a certified nonblocking producer hot-path API: it uses
/// an atomic compare-exchange guard to reject concurrent writers. Certified
/// capture paths must hold and call the single-owner [`Producer`] directly so
/// the hot path uses plain stores without read-modify-write operations.
pub struct SharedProducer {
    producer: UnsafeCell<Producer>,
    in_write: AtomicBool,
}

// SAFETY: every access to the inner `Producer` is guarded by `in_write`.
// Concurrent writes are rejected instead of serialized, preserving the
// single-producer contract without putting a lock in the steady state.
#[allow(unsafe_code)]
unsafe impl Sync for SharedProducer {}

struct SharedProducerWriteGuard<'a> {
    producer: &'a SharedProducer,
}

impl<'a> Drop for SharedProducerWriteGuard<'a> {
    #[inline(always)]
    fn drop(&mut self) {
        self.producer.in_write.store(false, Ordering::Release);
    }
}

impl SharedProducer {
    /// Creates a shared owner around an already-attached single producer.
    pub fn new(producer: Producer) -> Self {
        Self {
            producer: UnsafeCell::new(producer),
            in_write: AtomicBool::new(false),
        }
    }

    #[inline(always)]
    fn enter(&self) -> Result<SharedProducerWriteGuard<'_>, SharedProducerWriteError> {
        if self
            .in_write
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(SharedProducerWriteError::ConcurrentWrite);
        }
        Ok(SharedProducerWriteGuard { producer: self })
    }

    #[inline(always)]
    #[allow(unsafe_code)]
    #[allow(clippy::mut_from_ref)]
    fn producer_mut(&self) -> &mut Producer {
        // SAFETY: `enter` must be held by callers before this method is used.
        unsafe { &mut *self.producer.get() }
    }

    /// Writes one payload into the queue.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn write(&self, payload: &[u8]) -> Result<(), SharedProducerWriteError> {
        let _guard = self.enter()?;
        self.producer_mut().write(payload)?;
        Ok(())
    }

    /// Writes one payload and returns the producer write-counter snapshot after
    /// publication.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn write_and_snapshot(&self, payload: &[u8]) -> Result<u64, SharedProducerWriteError> {
        let _guard = self.enter()?;
        let producer = self.producer_mut();
        producer.write(payload)?;
        Ok(producer.write_counter_snapshot())
    }

    /// Writes one logical payload from caller-owned byte slices into the queue.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn write_vectored(&self, parts: &[&[u8]]) -> Result<(), SharedProducerWriteError> {
        let _guard = self.enter()?;
        self.producer_mut().write_vectored(parts)?;
        Ok(())
    }

    /// Writes one logical payload and returns the producer write-counter
    /// snapshot after publication.
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn write_vectored_and_snapshot(
        &self,
        parts: &[&[u8]],
    ) -> Result<u64, SharedProducerWriteError> {
        let _guard = self.enter()?;
        let producer = self.producer_mut();
        producer.write_vectored(parts)?;
        Ok(producer.write_counter_snapshot())
    }

    /// Writes one payload into the queue (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn write(&self, payload: &[u8]) -> Result<(), SharedProducerWriteError> {
        let _guard = self.enter()?;
        unsafe { self.producer_mut().write(payload) }?;
        Ok(())
    }

    /// Writes one payload and returns the producer write-counter snapshot after
    /// publication (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn write_and_snapshot(
        &self,
        payload: &[u8],
    ) -> Result<u64, SharedProducerWriteError> {
        let _guard = self.enter()?;
        let producer = self.producer_mut();
        unsafe { producer.write(payload) }?;
        Ok(producer.write_counter_snapshot())
    }

    /// Writes one logical payload from caller-owned byte slices into the queue
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn write_vectored(&self, parts: &[&[u8]]) -> Result<(), SharedProducerWriteError> {
        let _guard = self.enter()?;
        unsafe { self.producer_mut().write_vectored(parts) }?;
        Ok(())
    }

    /// Writes one logical payload and returns the producer write-counter
    /// snapshot after publication (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn write_vectored_and_snapshot(
        &self,
        parts: &[&[u8]],
    ) -> Result<u64, SharedProducerWriteError> {
        let _guard = self.enter()?;
        let producer = self.producer_mut();
        unsafe { producer.write_vectored(parts) }?;
        Ok(producer.write_counter_snapshot())
    }
}

impl Producer {
    pub(crate) fn new(shared: Arc<SharedQueue>) -> Self {
        let read = shared.read_counter().load(Ordering::Acquire);
        let write = shared.write_counter().load(Ordering::Relaxed);
        let p_next = shared.offset_for_cursor(read);
        Self {
            queue_bytes: shared.layout.queue_bytes,
            queue_bytes_u64: shared.layout.queue_bytes_u64,
            block_alignment: shared.layout.block_alignment,
            write_block_bytes: shared.layout.write_block_bytes,
            max_payload_bytes: shared.layout.max_payload_bytes,
            double_mapped: shared.is_double_mapped(),
            p_local: read,
            p_next,
            p_cached_write: read,
            p_write_floor: write.max(read),
            shared,
        }
    }

    /// Writes one payload into the queue (overwrite-permitted backend).
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn write(&mut self, payload: &[u8]) -> Result<(), WriteError> {
        self.write_impl(payload)
    }

    /// Writes one logical payload from caller-owned byte slices into the queue
    /// (overwrite-permitted backend).
    #[cfg(feature = "overwrite_permitted")]
    #[inline(always)]
    pub fn write_vectored(&mut self, parts: &[&[u8]]) -> Result<(), WriteError> {
        self.write_vectored_impl(parts)
    }

    /// Writes one payload into the queue (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[allow(unsafe_code)]
    #[inline(always)]
    pub unsafe fn write(&mut self, payload: &[u8]) -> Result<(), WriteError> {
        self.write_impl(payload)
    }

    /// Writes one logical payload from caller-owned byte slices into the queue
    /// (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[allow(unsafe_code)]
    #[inline(always)]
    pub unsafe fn write_vectored(&mut self, parts: &[&[u8]]) -> Result<(), WriteError> {
        self.write_vectored_impl(parts)
    }

    /// Reserves one record slot for zero-copy writing (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn reserve(&mut self, payload_len: usize) -> Result<Reservation, WriteError> {
        if payload_len > self.max_payload_bytes {
            return Err(WriteError::PayloadTooLarge {
                payload_len,
                max_payload_bytes: self.max_payload_bytes,
            });
        }

        let stride = record_stride(payload_len, self.block_alignment).ok_or(
            WriteError::StrideExceedsQueue {
                stride: usize::MAX,
                queue_bytes: self.queue_bytes,
            },
        )?;
        if stride > self.queue_bytes {
            return Err(WriteError::StrideExceedsQueue {
                stride,
                queue_bytes: self.queue_bytes,
            });
        }

        let new_end = self
            .p_local
            .checked_add(stride as u64)
            .ok_or(WriteError::CursorOverflow)?;

        self.p_local = new_end;
        self.publish_write_counter()?;

        record::store_record_payload_len(
            self.shared.buffer_base_ptr(),
            self.p_next,
            payload_len as u32,
        );

        Ok(Reservation {
            record_offset: self.p_next,
            payload_len,
            stride,
            end: new_end,
        })
    }

    /// Returns mutable payload segments for a reservation (`no_overwrite` backend).
    ///
    /// Segment-2 is `Some` when the payload wraps in single-map mode.
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance and that
    /// the returned slices are only used until `flush`.
    #[cfg(feature = "no_overwrite")]
    #[allow(unsafe_code)]
    pub unsafe fn payload_segments_mut<'a>(
        &'a mut self,
        reservation: &Reservation,
    ) -> (&'a mut [u8], Option<&'a mut [u8]>) {
        let segments = record::payload_segments(
            reservation.record_offset,
            reservation.payload_len,
            self.queue_bytes,
        );
        // SAFETY: reservation offsets/lengths were produced by `reserve` for
        // this queue instance and stay within mapped queue bounds.
        let first = unsafe {
            slice::from_raw_parts_mut(
                self.shared.ptr_for_offset_mut(segments.first.0),
                segments.first.1,
            )
        };
        // SAFETY: same invariant as `first`; wrapped segment is validated by
        // `payload_segments` against queue capacity.
        let second = segments.second.map(|(off, len)| unsafe {
            slice::from_raw_parts_mut(self.shared.ptr_for_offset_mut(off), len)
        });
        (first, second)
    }

    /// Publishes a reserved record (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees payload bytes are fully written for this reservation.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn flush(&mut self, reservation: Reservation) {
        debug_assert_eq!(reservation.record_offset, self.p_next);
        debug_assert_eq!(reservation.end, self.p_local);
        self.shared
            .read_counter()
            .store(reservation.end, Ordering::Release);
        self.p_next = self.shared.advance_offset(self.p_next, reservation.stride);
    }

    /// Zero-copy writer convenience helper (`no_overwrite` backend).
    ///
    /// # Safety
    /// Caller guarantees overwrite never occurs for this queue instance.
    #[cfg(feature = "no_overwrite")]
    #[inline(always)]
    #[allow(unsafe_code)]
    pub unsafe fn write_with(
        &mut self,
        payload_len: usize,
        f: impl FnOnce(&mut [u8], Option<&mut [u8]>),
    ) -> Result<(), WriteError> {
        let reservation = self.reserve(payload_len)?;
        {
            let (first, second) = self.payload_segments_mut(&reservation);
            f(first, second);
        }
        self.flush(reservation);
        Ok(())
    }

    #[inline(always)]
    fn write_impl(&mut self, payload: &[u8]) -> Result<(), WriteError> {
        let payload_len = payload.len();
        if payload_len > self.max_payload_bytes {
            return Err(WriteError::PayloadTooLarge {
                payload_len,
                max_payload_bytes: self.max_payload_bytes,
            });
        }

        let stride = record_stride(payload_len, self.block_alignment).ok_or(
            WriteError::StrideExceedsQueue {
                stride: usize::MAX,
                queue_bytes: self.queue_bytes,
            },
        )?;
        if stride > self.queue_bytes {
            return Err(WriteError::StrideExceedsQueue {
                stride,
                queue_bytes: self.queue_bytes,
            });
        }

        let new_end = self
            .p_local
            .checked_add(stride as u64)
            .ok_or(WriteError::CursorOverflow)?;

        // Step 1: advance local cursor.
        self.p_local = new_end;

        // Step 2: publish reservation/overwrite bound.
        self.publish_write_counter()?;

        // Step 3: copy header + payload.
        record::store_record_payload_len(
            self.shared.buffer_base_ptr(),
            self.p_next,
            payload_len as u32,
        );

        if self.double_mapped {
            atomic_copy::copy_into_ring(
                self.shared
                    .ptr_for_contiguous_offset_mut(self.p_next + HEADER_BYTES),
                payload.as_ptr(),
                payload_len,
            );
        } else {
            let segments = record::payload_segments(self.p_next, payload_len, self.queue_bytes);
            if segments.first.1 != 0 {
                atomic_copy::copy_into_ring(
                    self.shared.ptr_for_offset_mut(segments.first.0),
                    payload.as_ptr(),
                    segments.first.1,
                );
            }
            if let Some((off, len)) = segments.second {
                atomic_copy::copy_into_ring(
                    self.shared.ptr_for_offset_mut(off),
                    payload[segments.first.1..].as_ptr(),
                    len,
                );
            }
        }

        // Step 4: publish committed end.
        self.shared
            .read_counter()
            .store(self.p_local, Ordering::Release);

        // Step 5: advance pointer.
        self.p_next = self.shared.advance_offset(self.p_next, stride);
        Ok(())
    }

    #[inline(always)]
    fn write_vectored_impl(&mut self, parts: &[&[u8]]) -> Result<(), WriteError> {
        let mut payload_len = 0usize;
        for part in parts {
            payload_len =
                payload_len
                    .checked_add(part.len())
                    .ok_or(WriteError::PayloadTooLarge {
                        payload_len: usize::MAX,
                        max_payload_bytes: self.max_payload_bytes,
                    })?;
        }
        if payload_len > self.max_payload_bytes {
            return Err(WriteError::PayloadTooLarge {
                payload_len,
                max_payload_bytes: self.max_payload_bytes,
            });
        }

        let stride = record_stride(payload_len, self.block_alignment).ok_or(
            WriteError::StrideExceedsQueue {
                stride: usize::MAX,
                queue_bytes: self.queue_bytes,
            },
        )?;
        if stride > self.queue_bytes {
            return Err(WriteError::StrideExceedsQueue {
                stride,
                queue_bytes: self.queue_bytes,
            });
        }

        let new_end = self
            .p_local
            .checked_add(stride as u64)
            .ok_or(WriteError::CursorOverflow)?;

        self.p_local = new_end;
        self.publish_write_counter()?;

        record::store_record_payload_len(
            self.shared.buffer_base_ptr(),
            self.p_next,
            payload_len as u32,
        );

        if self.double_mapped {
            atomic_copy::copy_vectored_into_ring(
                self.shared
                    .ptr_for_contiguous_offset_mut(self.p_next + HEADER_BYTES),
                parts,
                0,
                payload_len,
            );
        } else {
            let segments = record::payload_segments(self.p_next, payload_len, self.queue_bytes);
            if segments.first.1 != 0 {
                atomic_copy::copy_vectored_into_ring(
                    self.shared.ptr_for_offset_mut(segments.first.0),
                    parts,
                    0,
                    segments.first.1,
                );
            }
            if let Some((off, len)) = segments.second {
                atomic_copy::copy_vectored_into_ring(
                    self.shared.ptr_for_offset_mut(off),
                    parts,
                    segments.first.1,
                    len,
                );
            }
        }

        self.shared
            .read_counter()
            .store(self.p_local, Ordering::Release);
        self.p_next = self.shared.advance_offset(self.p_next, stride);
        Ok(())
    }

    #[inline(always)]
    fn publish_write_counter(&mut self) -> Result<(), WriteError> {
        if self.write_block_bytes == 0 {
            let to_publish = self.p_local.max(self.p_write_floor);
            self.p_write_floor = to_publish;
            self.p_cached_write = to_publish;
            self.shared
                .write_counter()
                .store(to_publish, Ordering::Relaxed);
            return Ok(());
        }

        if self.p_cached_write < self.p_local {
            let block = self.write_block_bytes as u64;
            let mask = block - 1;
            let aligned = self
                .p_local
                .checked_add(mask)
                .ok_or(WriteError::CursorOverflow)?
                & !mask;
            let to_publish = aligned.max(self.p_write_floor);
            self.p_cached_write = to_publish;
            self.p_write_floor = to_publish;
            self.shared
                .write_counter()
                .store(to_publish, Ordering::Relaxed);
        }

        Ok(())
    }

    /// Returns producer local cursor (bytes).
    pub fn local_cursor(&self) -> u64 {
        self.p_local
    }

    /// Returns configured queue bytes.
    pub fn queue_bytes(&self) -> usize {
        self.queue_bytes
    }

    /// Returns configured write-counter reservation block bytes.
    pub fn write_block_bytes(&self) -> usize {
        self.write_block_bytes
    }

    /// Returns the current shared `write_counter` snapshot.
    pub fn write_counter_snapshot(&self) -> u64 {
        self.shared.write_counter().load(Ordering::Relaxed)
    }

    /// Returns the current shared `read_counter` snapshot.
    pub fn read_counter_snapshot(&self) -> u64 {
        self.shared.read_counter().load(Ordering::Acquire)
    }

    /// Returns whether producer cached all non-counter config values at attach/init.
    pub fn cached_config_matches_layout(&self) -> bool {
        self.queue_bytes == self.shared.layout.queue_bytes
            && self.block_alignment == self.shared.layout.block_alignment
            && self.write_block_bytes == self.shared.layout.write_block_bytes
            && self.max_payload_bytes == self.shared.layout.max_payload_bytes
            && self.queue_bytes_u64 == self.shared.layout.queue_bytes_u64
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.shared.release_producer_lease();
    }
}

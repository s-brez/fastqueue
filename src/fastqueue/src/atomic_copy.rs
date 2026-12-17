//! UI-016: overwrite-safe atomic copy backend.
//!
//! This module provides compile-time-selected copy primitives. In
//! `overwrite_permitted` builds, header and payload transfers use fixed-width
//! `AtomicU32` operations. In `no_overwrite` builds, plain non-atomic copies are
//! used and callers must uphold the no-overwrite safety contract.

#[cfg(feature = "overwrite_permitted")]
use core::sync::atomic::Ordering;

#[cfg(feature = "overwrite_permitted")]
const ATOMIC_COPY_UNROLL_BYTES: usize = 32;

/// Stores `payload_len` at the record header (`record_ptr`).
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn store_payload_len(record_ptr: *mut u8, payload_len: u32) {
    #[cfg(feature = "overwrite_permitted")]
    {
        debug_assert_eq!((record_ptr as usize) & 0x3, 0);
        let ptr = record_ptr as *mut core::sync::atomic::AtomicU32;
        // SAFETY: caller provides a valid record header pointer aligned to 4
        // bytes; overwrite-permitted backend requires AtomicU32 writes.
        unsafe { (*ptr).store(payload_len.to_le(), Ordering::Relaxed) };
    }
    #[cfg(feature = "no_overwrite")]
    {
        // SAFETY: caller provides a valid record header pointer; unaligned
        // access is required by the packed wire format.
        unsafe { core::ptr::write_unaligned(record_ptr as *mut u32, payload_len.to_le()) };
    }
}

/// Loads `payload_len` from the record header (`record_ptr`).
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn load_payload_len(record_ptr: *const u8) -> u32 {
    #[cfg(feature = "overwrite_permitted")]
    {
        debug_assert_eq!((record_ptr as usize) & 0x3, 0);
        let ptr = record_ptr as *const core::sync::atomic::AtomicU32;
        // SAFETY: caller provides a valid record header pointer aligned to 4
        // bytes; overwrite-permitted backend requires AtomicU32 loads.
        let v = unsafe { (*ptr).load(Ordering::Relaxed) };
        u32::from_le(v)
    }
    #[cfg(feature = "no_overwrite")]
    {
        // SAFETY: caller provides a valid record header pointer; unaligned
        // access is required by the packed wire format.
        let v = unsafe { core::ptr::read_unaligned(record_ptr as *const u32) };
        u32::from_le(v)
    }
}

/// Copies bytes into the ring payload region.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn copy_into_ring(dst: *mut u8, src: *const u8, len: usize) {
    #[cfg(feature = "overwrite_permitted")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { atomic_copy_store_u32(dst, src, len) };
    }
    #[cfg(feature = "no_overwrite")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { core::ptr::copy_nonoverlapping(src, dst, len) };
    }
}

/// Copies a range from a logical concatenation of byte slices into the ring
/// payload region.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn copy_vectored_into_ring(
    dst: *mut u8,
    parts: &[&[u8]],
    src_offset: usize,
    len: usize,
) {
    #[cfg(feature = "overwrite_permitted")]
    {
        // SAFETY: caller validates destination range, logical source range,
        // and 4-byte destination alignment.
        unsafe { atomic_copy_store_u32_vectored(dst, parts, src_offset, len) };
    }
    #[cfg(feature = "no_overwrite")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { copy_nonoverlapping_vectored(dst, parts, src_offset, len) };
    }
}

/// Copies bytes from the ring payload region into caller output.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn copy_from_ring(dst: *mut u8, src: *const u8, len: usize) {
    #[cfg(feature = "overwrite_permitted")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { atomic_copy_load_u32(dst, src, len) };
    }
    #[cfg(feature = "no_overwrite")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { core::ptr::copy_nonoverlapping(src, dst, len) };
    }
}

/// Copies bytes from the ring payload region into caller output and reports the
/// exact copied bytes to `observe` in source order.
#[inline(always)]
#[allow(unsafe_code)]
pub(crate) fn copy_from_ring_observing<E>(
    dst: *mut u8,
    src: *const u8,
    len: usize,
    observe: &mut impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    #[cfg(feature = "overwrite_permitted")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { atomic_copy_load_u32_observing(dst, src, len, observe) }
    }
    #[cfg(feature = "no_overwrite")]
    {
        // SAFETY: caller validates source/destination ranges and length.
        unsafe { core::ptr::copy_nonoverlapping(src, dst, len) };
        // SAFETY: caller validates the source range for `len` bytes.
        let bytes = unsafe { core::slice::from_raw_parts(src, len) };
        observe(bytes)
    }
}

#[inline(always)]
fn seek_part(parts: &[&[u8]], mut offset: usize) -> (usize, usize) {
    let mut part_idx = 0usize;
    while part_idx < parts.len() {
        let part_len = parts[part_idx].len();
        if offset < part_len {
            return (part_idx, offset);
        }
        offset -= part_len;
        part_idx += 1;
    }
    (part_idx, 0)
}

#[inline(always)]
fn advance_empty_parts(parts: &[&[u8]], part_idx: &mut usize, part_pos: &mut usize) {
    while *part_idx < parts.len() && *part_pos == parts[*part_idx].len() {
        *part_idx += 1;
        *part_pos = 0;
    }
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_store_u32_word(dst: *mut u8, src: *const u8, offset: usize) {
    let word = unsafe { core::ptr::read_unaligned(src.add(offset) as *const u32) };
    let atom = unsafe { dst.add(offset) as *mut core::sync::atomic::AtomicU32 };
    unsafe { (*atom).store(word, Ordering::Relaxed) };
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_store_u32_value(dst: *mut u8, offset: usize, word: u32) {
    let atom = unsafe { dst.add(offset) as *mut core::sync::atomic::AtomicU32 };
    unsafe { (*atom).store(word, Ordering::Relaxed) };
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_load_u32_word(dst: *mut u8, src: *const u8, offset: usize) {
    let atom = unsafe { src.add(offset) as *const core::sync::atomic::AtomicU32 };
    let word = unsafe { (*atom).load(Ordering::Relaxed) };
    unsafe { core::ptr::write_unaligned(dst.add(offset) as *mut u32, word) };
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_copy_store_u32(dst: *mut u8, src: *const u8, len: usize) {
    debug_assert_eq!((dst as usize) & 0x3, 0);

    let chunk_len = len & !0x3;
    let mut i = 0usize;
    while chunk_len - i >= ATOMIC_COPY_UNROLL_BYTES {
        unsafe { atomic_store_u32_word(dst, src, i) };
        unsafe { atomic_store_u32_word(dst, src, i + 4) };
        unsafe { atomic_store_u32_word(dst, src, i + 8) };
        unsafe { atomic_store_u32_word(dst, src, i + 12) };
        unsafe { atomic_store_u32_word(dst, src, i + 16) };
        unsafe { atomic_store_u32_word(dst, src, i + 20) };
        unsafe { atomic_store_u32_word(dst, src, i + 24) };
        unsafe { atomic_store_u32_word(dst, src, i + 28) };
        i += ATOMIC_COPY_UNROLL_BYTES;
    }
    while i < chunk_len {
        unsafe { atomic_store_u32_word(dst, src, i) };
        i += 4;
    }

    let tail = len & 0x3;
    if tail != 0 {
        let mut tmp = [0u8; 4];
        unsafe { core::ptr::copy_nonoverlapping(src.add(chunk_len), tmp.as_mut_ptr(), tail) };
        unsafe { atomic_store_u32_value(dst, chunk_len, u32::from_ne_bytes(tmp)) };
    }
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn read_vectored_u32(parts: &[&[u8]], part_idx: &mut usize, part_pos: &mut usize) -> u32 {
    advance_empty_parts(parts, part_idx, part_pos);
    if *part_idx < parts.len() && parts[*part_idx].len() - *part_pos >= 4 {
        let ptr = unsafe { parts[*part_idx].as_ptr().add(*part_pos) as *const u32 };
        let word = unsafe { core::ptr::read_unaligned(ptr) };
        *part_pos += 4;
        return word;
    }

    let mut tmp = [0u8; 4];
    let mut copied = 0usize;
    while copied < 4 {
        advance_empty_parts(parts, part_idx, part_pos);
        debug_assert!(*part_idx < parts.len());
        let part = parts[*part_idx];
        let take = (4 - copied).min(part.len() - *part_pos);
        unsafe {
            core::ptr::copy_nonoverlapping(
                part.as_ptr().add(*part_pos),
                tmp.as_mut_ptr().add(copied),
                take,
            )
        };
        copied += take;
        *part_pos += take;
    }
    u32::from_ne_bytes(tmp)
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn read_vectored_tail(
    parts: &[&[u8]],
    part_idx: &mut usize,
    part_pos: &mut usize,
    tail: usize,
) -> u32 {
    let mut tmp = [0u8; 4];
    let mut copied = 0usize;
    while copied < tail {
        advance_empty_parts(parts, part_idx, part_pos);
        debug_assert!(*part_idx < parts.len());
        let part = parts[*part_idx];
        let take = (tail - copied).min(part.len() - *part_pos);
        unsafe {
            core::ptr::copy_nonoverlapping(
                part.as_ptr().add(*part_pos),
                tmp.as_mut_ptr().add(copied),
                take,
            )
        };
        copied += take;
        *part_pos += take;
    }
    u32::from_ne_bytes(tmp)
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_copy_store_u32_vectored(
    dst: *mut u8,
    parts: &[&[u8]],
    src_offset: usize,
    len: usize,
) {
    debug_assert_eq!((dst as usize) & 0x3, 0);

    let (mut part_idx, mut part_pos) = seek_part(parts, src_offset);
    let chunk_len = len & !0x3;
    let mut i = 0usize;
    while chunk_len - i >= ATOMIC_COPY_UNROLL_BYTES {
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 4, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 8, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 12, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 16, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 20, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 24, word) };
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i + 28, word) };
        i += ATOMIC_COPY_UNROLL_BYTES;
    }
    while i < chunk_len {
        let word = unsafe { read_vectored_u32(parts, &mut part_idx, &mut part_pos) };
        unsafe { atomic_store_u32_value(dst, i, word) };
        i += 4;
    }

    let tail = len & 0x3;
    if tail != 0 {
        let word = unsafe { read_vectored_tail(parts, &mut part_idx, &mut part_pos, tail) };
        unsafe { atomic_store_u32_value(dst, chunk_len, word) };
    }
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_copy_load_u32(dst: *mut u8, src: *const u8, len: usize) {
    debug_assert_eq!((src as usize) & 0x3, 0);

    let chunk_len = len & !0x3;
    let mut i = 0usize;
    while chunk_len - i >= ATOMIC_COPY_UNROLL_BYTES {
        unsafe { atomic_load_u32_word(dst, src, i) };
        unsafe { atomic_load_u32_word(dst, src, i + 4) };
        unsafe { atomic_load_u32_word(dst, src, i + 8) };
        unsafe { atomic_load_u32_word(dst, src, i + 12) };
        unsafe { atomic_load_u32_word(dst, src, i + 16) };
        unsafe { atomic_load_u32_word(dst, src, i + 20) };
        unsafe { atomic_load_u32_word(dst, src, i + 24) };
        unsafe { atomic_load_u32_word(dst, src, i + 28) };
        i += ATOMIC_COPY_UNROLL_BYTES;
    }
    while i < chunk_len {
        unsafe { atomic_load_u32_word(dst, src, i) };
        i += 4;
    }

    let tail = len & 0x3;
    if tail != 0 {
        let atom = unsafe { src.add(chunk_len) as *const core::sync::atomic::AtomicU32 };
        let word = unsafe { (*atom).load(Ordering::Relaxed) };
        let bytes = word.to_ne_bytes();
        unsafe { core::ptr::copy_nonoverlapping(bytes.as_ptr(), dst.add(chunk_len), tail) };
    }
}

#[cfg(feature = "overwrite_permitted")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn atomic_copy_load_u32_observing<E>(
    dst: *mut u8,
    src: *const u8,
    len: usize,
    observe: &mut impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    debug_assert_eq!((src as usize) & 0x3, 0);

    const OBSERVE_CHUNK_BYTES: usize = 256;

    let chunk_len = len & !0x3;
    let mut i = 0usize;
    let mut observed_start = 0usize;
    while chunk_len - i >= ATOMIC_COPY_UNROLL_BYTES {
        unsafe { atomic_load_u32_word(dst, src, i) };
        unsafe { atomic_load_u32_word(dst, src, i + 4) };
        unsafe { atomic_load_u32_word(dst, src, i + 8) };
        unsafe { atomic_load_u32_word(dst, src, i + 12) };
        unsafe { atomic_load_u32_word(dst, src, i + 16) };
        unsafe { atomic_load_u32_word(dst, src, i + 20) };
        unsafe { atomic_load_u32_word(dst, src, i + 24) };
        unsafe { atomic_load_u32_word(dst, src, i + 28) };
        i += ATOMIC_COPY_UNROLL_BYTES;
        if i - observed_start >= OBSERVE_CHUNK_BYTES {
            let copied =
                unsafe { core::slice::from_raw_parts(dst.add(observed_start), i - observed_start) };
            observe(copied)?;
            observed_start = i;
        }
    }

    let tail = len & 0x3;
    while i < chunk_len {
        unsafe { atomic_load_u32_word(dst, src, i) };
        i += 4;
    }
    debug_assert_eq!(i, chunk_len);
    if tail != 0 {
        let atom = unsafe { src.add(chunk_len) as *const core::sync::atomic::AtomicU32 };
        let word = unsafe { (*atom).load(Ordering::Relaxed) };
        let bytes = word.to_ne_bytes();
        unsafe { core::ptr::copy_nonoverlapping(bytes.as_ptr(), dst.add(chunk_len), tail) };
    }
    if observed_start < len {
        let copied_len = len - observed_start;
        let copied = unsafe { core::slice::from_raw_parts(dst.add(observed_start), copied_len) };
        observe(copied)?;
    }
    Ok(())
}

#[cfg(feature = "no_overwrite")]
#[inline(always)]
#[allow(unsafe_code)]
unsafe fn copy_nonoverlapping_vectored(
    dst: *mut u8,
    parts: &[&[u8]],
    src_offset: usize,
    len: usize,
) {
    let (mut part_idx, mut part_pos) = seek_part(parts, src_offset);
    let mut copied = 0usize;
    while copied < len {
        advance_empty_parts(parts, &mut part_idx, &mut part_pos);
        debug_assert!(part_idx < parts.len());
        let part = parts[part_idx];
        let take = (len - copied).min(part.len() - part_pos);
        unsafe {
            core::ptr::copy_nonoverlapping(part.as_ptr().add(part_pos), dst.add(copied), take)
        };
        copied += take;
        part_pos += take;
    }
}

#[cfg(test)]
mod tests {
    use super::copy_from_ring_observing;

    #[repr(align(4))]
    struct Aligned<const N: usize>([u8; N]);

    #[cfg(feature = "overwrite_permitted")]
    #[test]
    fn overwrite_permitted_tail_copy_uses_full_u32_word_expected() {
        let src = [0x11u8, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77];

        for len in [1usize, 2, 3, 5, 6, 7] {
            let mut dst = Aligned([0xaau8; 12]);

            super::copy_into_ring(dst.0.as_mut_ptr(), src.as_ptr(), len);

            let chunk_len = len & !0x3;
            let final_word_end = chunk_len + 4;
            assert_eq!(&dst.0[..len], &src[..len]);
            assert!(
                dst.0[len..final_word_end].iter().all(|byte| *byte == 0),
                "tail len {len} must zero-fill the unused bytes in the final AtomicU32 word"
            );
            assert!(
                dst.0[final_word_end..].iter().all(|byte| *byte == 0xaa),
                "tail len {len} must not write beyond the final AtomicU32 word"
            );
        }
    }

    #[test]
    fn copy_from_ring_observing_reports_exact_copied_bytes_in_order() {
        const LEN: usize = 301;
        const SOURCE_LEN: usize = (LEN + 3) & !0x3;

        let mut src = Aligned([0u8; SOURCE_LEN]);
        for (idx, byte) in src.0[..LEN].iter_mut().enumerate() {
            *byte = ((idx.wrapping_mul(131).wrapping_add(17)) & 0xff) as u8;
        }

        let mut dst = [0u8; LEN];
        let mut observed = Vec::new();
        let result: Result<(), core::convert::Infallible> =
            copy_from_ring_observing(dst.as_mut_ptr(), src.0.as_ptr(), LEN, &mut |bytes| {
                observed.extend_from_slice(bytes);
                Ok(())
            });

        assert!(result.is_ok());
        assert_eq!(&dst[..], &src.0[..LEN]);
        assert_eq!(&observed[..], &src.0[..LEN]);
    }
}

use super::*;

#[inline(always)]
pub(super) fn copy_payload_range_from_ring(
    shared: &SharedQueue,
    record_offset: usize,
    queue_bytes: usize,
    double_mapped: bool,
    source_offset: usize,
    out: &mut [u8],
) {
    if out.is_empty() {
        return;
    }
    let misalignment = source_offset & 0x3;
    if misalignment != 0 {
        let aligned_source_offset = source_offset - misalignment;
        let mut word = [0u8; 4];
        copy_payload_range_from_ring_aligned(
            shared,
            record_offset,
            queue_bytes,
            double_mapped,
            aligned_source_offset,
            &mut word,
        );
        let prefix_len = (4 - misalignment).min(out.len());
        out[..prefix_len].copy_from_slice(&word[misalignment..misalignment + prefix_len]);
        if prefix_len == out.len() {
            return;
        }
        copy_payload_range_from_ring_aligned(
            shared,
            record_offset,
            queue_bytes,
            double_mapped,
            source_offset + prefix_len,
            &mut out[prefix_len..],
        );
        return;
    }
    copy_payload_range_from_ring_aligned(
        shared,
        record_offset,
        queue_bytes,
        double_mapped,
        source_offset,
        out,
    );
}

#[inline(always)]
pub(super) fn copy_payload_range_from_ring_observing(
    shared: &SharedQueue,
    record_offset: usize,
    queue_bytes: usize,
    double_mapped: bool,
    source_offset: usize,
    out: &mut [u8],
    mut observe: impl FnMut(&[u8]) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    if out.is_empty() {
        return Ok(());
    }
    let misalignment = source_offset & 0x3;
    if misalignment != 0 {
        let aligned_source_offset = source_offset - misalignment;
        let mut word = [0u8; 4];
        copy_payload_range_from_ring_aligned_observing(
            shared,
            record_offset,
            queue_bytes,
            double_mapped,
            aligned_source_offset,
            &mut word,
            |_| Ok(()),
        )?;
        let prefix_len = (4 - misalignment).min(out.len());
        out[..prefix_len].copy_from_slice(&word[misalignment..misalignment + prefix_len]);
        observe(&word[misalignment..misalignment + prefix_len])?;
        if prefix_len == out.len() {
            return Ok(());
        }
        copy_payload_range_from_ring_aligned_observing(
            shared,
            record_offset,
            queue_bytes,
            double_mapped,
            source_offset + prefix_len,
            &mut out[prefix_len..],
            observe,
        )?;
        return Ok(());
    }
    copy_payload_range_from_ring_aligned_observing(
        shared,
        record_offset,
        queue_bytes,
        double_mapped,
        source_offset,
        out,
        observe,
    )
}

#[inline(always)]
pub(super) fn copy_payload_range_from_ring_aligned(
    shared: &SharedQueue,
    record_offset: usize,
    queue_bytes: usize,
    double_mapped: bool,
    source_offset: usize,
    out: &mut [u8],
) {
    if out.is_empty() {
        return;
    }
    debug_assert_eq!(source_offset & 0x3, 0);
    let payload_offset = record_offset + HEADER_BYTES + source_offset;
    if double_mapped {
        atomic_copy::copy_from_ring(
            out.as_mut_ptr(),
            shared.ptr_for_contiguous_offset(payload_offset),
            out.len(),
        );
    } else {
        let source = payload_offset % queue_bytes;
        if source + out.len() <= queue_bytes {
            atomic_copy::copy_from_ring(out.as_mut_ptr(), shared.ptr_for_offset(source), out.len());
        } else {
            let first_len = queue_bytes - source;
            atomic_copy::copy_from_ring(out.as_mut_ptr(), shared.ptr_for_offset(source), first_len);
            let second_len = out.len() - first_len;
            atomic_copy::copy_from_ring(
                out[first_len..].as_mut_ptr(),
                shared.ptr_for_offset(0),
                second_len,
            );
        }
    }
}

#[inline(always)]
pub(super) fn copy_payload_range_from_ring_aligned_observing(
    shared: &SharedQueue,
    record_offset: usize,
    queue_bytes: usize,
    double_mapped: bool,
    source_offset: usize,
    out: &mut [u8],
    observe: impl FnMut(&[u8]) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    if out.is_empty() {
        return Ok(());
    }
    debug_assert_eq!(source_offset & 0x3, 0);
    let payload_offset = record_offset + HEADER_BYTES + source_offset;
    let mut observe = observe;
    if double_mapped {
        return atomic_copy::copy_from_ring_observing(
            out.as_mut_ptr(),
            shared.ptr_for_contiguous_offset(payload_offset),
            out.len(),
            &mut observe,
        );
    }
    let source = payload_offset % queue_bytes;
    if source + out.len() <= queue_bytes {
        atomic_copy::copy_from_ring_observing(
            out.as_mut_ptr(),
            shared.ptr_for_offset(source),
            out.len(),
            &mut observe,
        )
    } else {
        let first_len = queue_bytes - source;
        atomic_copy::copy_from_ring_observing(
            out.as_mut_ptr(),
            shared.ptr_for_offset(source),
            first_len,
            &mut observe,
        )?;
        let second_len = out.len() - first_len;
        atomic_copy::copy_from_ring_observing(
            out[first_len..].as_mut_ptr(),
            shared.ptr_for_offset(0),
            second_len,
            &mut observe,
        )
    }
}

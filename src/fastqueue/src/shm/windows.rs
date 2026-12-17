use super::*;

#[cfg(windows)]
pub(super) fn create_windows(layout: &QueueLayout) -> Result<SharedMapping, FastQueueError> {
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Memory::{
        CreateFileMappingW, MapViewOfFile, UnmapViewOfFile, FILE_MAP_ALL_ACCESS,
        MEMORY_MAPPED_VIEW_ADDRESS, PAGE_READWRITE,
    };
    use windows_sys::Win32::System::Threading::CreateMutexW;

    let (map_high, map_low) = split_u64(layout.map_bytes as u64);
    let raw_handle = unsafe {
        CreateFileMappingW(
            INVALID_HANDLE_VALUE,
            std::ptr::null(),
            PAGE_READWRITE,
            map_high,
            map_low,
            std::ptr::null(),
        )
    };
    if raw_handle.is_null() {
        return Err(FastQueueError::os(
            "CreateFileMappingW",
            std::io::Error::last_os_error(),
        ));
    }

    let header_view =
        unsafe { MapViewOfFile(raw_handle, FILE_MAP_ALL_ACCESS, 0, 0, layout.map_bytes) };
    if header_view.Value.is_null() {
        unsafe {
            CloseHandle(raw_handle);
        }
        return Err(FastQueueError::os(
            "MapViewOfFile(header view)",
            std::io::Error::last_os_error(),
        ));
    }

    let header_base = NonNull::new(header_view.Value.cast::<u8>()).ok_or(
        FastQueueError::InvalidConfig("null windows header view pointer"),
    )?;
    let buffer_base = NonNull::new(unsafe { header_base.as_ptr().add(layout.header_bytes) })
        .ok_or(FastQueueError::InvalidConfig("null buffer pointer"))?;
    let mapping_handle = unsafe { OwnedHandle::from_raw_handle(raw_handle as RawHandle) };
    let producer_mutex_raw = unsafe { CreateMutexW(std::ptr::null(), 0, std::ptr::null()) };
    if producer_mutex_raw.is_null() {
        unsafe {
            UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                Value: header_base.as_ptr().cast(),
            });
        }
        return Err(FastQueueError::os(
            "CreateMutexW(producer lease)",
            std::io::Error::last_os_error(),
        ));
    }
    let producer_mutex = unsafe { OwnedHandle::from_raw_handle(producer_mutex_raw as RawHandle) };

    Ok(SharedMapping {
        header_base,
        buffer_base,
        map_len: layout.map_bytes,
        double_mapped: false,
        participant_rw: true,
        mapping_handle,
        producer_mutex,
        double_first_view: None,
        double_second_view: None,
        double_reserve_base: None,
    })
}

#[cfg(windows)]
pub(super) fn attach_windows(handle: AttachHandle) -> Result<SharedMapping, FastQueueError> {
    use windows_sys::Win32::System::Memory::{MapViewOfFile, FILE_MAP_ALL_ACCESS};

    let (mapping_handle, producer_mutex, mapping_len) = match handle {
        AttachHandle::WindowsHandle {
            handle,
            producer_mutex,
            mapping_len,
        } => (handle, producer_mutex, mapping_len),
    };

    if mapping_len == 0 {
        return Err(FastQueueError::InvalidConfig(
            "attach mapping_len must be non-zero",
        ));
    }

    let header_view = unsafe {
        MapViewOfFile(
            mapping_handle.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE,
            FILE_MAP_ALL_ACCESS,
            0,
            0,
            mapping_len,
        )
    };
    if header_view.Value.is_null() {
        return Err(FastQueueError::os(
            "MapViewOfFile(attach header view)",
            std::io::Error::last_os_error(),
        ));
    }

    let header_base = NonNull::new(header_view.Value.cast::<u8>())
        .ok_or(FastQueueError::InvalidConfig("null attach header pointer"))?;

    Ok(SharedMapping {
        header_base,
        buffer_base: header_base,
        map_len: mapping_len,
        double_mapped: false,
        participant_rw: true,
        mapping_handle,
        producer_mutex,
        double_first_view: None,
        double_second_view: None,
        double_reserve_base: None,
    })
}

#[cfg(windows)]
pub(super) fn export_handle_windows(
    mapping: &SharedMapping,
) -> Result<AttachHandle, FastQueueError> {
    use windows_sys::Win32::Foundation::{DuplicateHandle, DUPLICATE_SAME_ACCESS, HANDLE};
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    let mut dup_mapping: HANDLE = std::ptr::null_mut();
    let current = unsafe { GetCurrentProcess() };
    let ok_mapping = unsafe {
        DuplicateHandle(
            current,
            mapping.mapping_handle_raw(),
            current,
            &mut dup_mapping,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if ok_mapping == 0 || dup_mapping.is_null() {
        return Err(FastQueueError::os(
            "DuplicateHandle(mapping)",
            std::io::Error::last_os_error(),
        ));
    }

    let mut dup_mutex: HANDLE = std::ptr::null_mut();
    let ok_mutex = unsafe {
        DuplicateHandle(
            current,
            mapping.producer_mutex_raw(),
            current,
            &mut dup_mutex,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if ok_mutex == 0 || dup_mutex.is_null() {
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(dup_mapping);
        }
        return Err(FastQueueError::os(
            "DuplicateHandle(producer lease mutex)",
            std::io::Error::last_os_error(),
        ));
    }

    Ok(AttachHandle::WindowsHandle {
        handle: unsafe { OwnedHandle::from_raw_handle(dup_mapping as RawHandle) },
        producer_mutex: unsafe { OwnedHandle::from_raw_handle(dup_mutex as RawHandle) },
        mapping_len: mapping.map_len,
    })
}

#[cfg(windows)]
pub(super) fn acquire_producer_lease_windows(
    mapping: &SharedMapping,
) -> Result<(), FastQueueError> {
    use windows_sys::Win32::Foundation::{WAIT_ABANDONED, WAIT_OBJECT_0, WAIT_TIMEOUT};
    use windows_sys::Win32::System::Threading::WaitForSingleObject;

    match unsafe { WaitForSingleObject(mapping.producer_mutex_raw(), 0) } {
        WAIT_OBJECT_0 | WAIT_ABANDONED => Ok(()),
        WAIT_TIMEOUT => Err(FastQueueError::ProducerAlreadyAttached),
        _ => Err(FastQueueError::os(
            "WaitForSingleObject(producer lease mutex)",
            std::io::Error::last_os_error(),
        )),
    }
}

#[cfg(windows)]
pub(super) fn release_producer_lease_windows(mapping: &SharedMapping) {
    use windows_sys::Win32::System::Threading::ReleaseMutex;

    unsafe {
        ReleaseMutex(mapping.producer_mutex_raw());
    }
}

#[cfg(windows)]
pub(super) fn ensure_double_mapping_windows(
    mapping: &mut SharedMapping,
    layout: &QueueLayout,
) -> Result<(), FastQueueError> {
    use windows_sys::Win32::System::Memory::{
        MapViewOfFile3, UnmapViewOfFile, VirtualAlloc2, VirtualFree, MEMORY_MAPPED_VIEW_ADDRESS,
        MEM_RELEASE, MEM_REPLACE_PLACEHOLDER, MEM_RESERVE, MEM_RESERVE_PLACEHOLDER, PAGE_NOACCESS,
        PAGE_READWRITE,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    if mapping.double_mapped {
        return Ok(());
    }

    if !layout.is_double_map_eligible() {
        if layout.double_map_required {
            return Err(FastQueueError::DoubleMappingRequired);
        }
        return mapping.reset_single_mapping(layout.header_bytes);
    }

    let reserve_len = layout
        .queue_bytes
        .checked_mul(2)
        .ok_or(FastQueueError::InvalidConfig("double map length overflow"))?;
    let process = unsafe { GetCurrentProcess() };
    let reserve_ptr = unsafe {
        VirtualAlloc2(
            process,
            std::ptr::null(),
            reserve_len,
            MEM_RESERVE | MEM_RESERVE_PLACEHOLDER,
            PAGE_NOACCESS,
            std::ptr::null_mut(),
            0,
        )
    };
    if reserve_ptr.is_null() {
        return Err(FastQueueError::os(
            "VirtualAlloc2(MEM_RESERVE|MEM_RESERVE_PLACEHOLDER for double map)",
            std::io::Error::last_os_error(),
        ));
    }
    let reserve_ptr = NonNull::new(reserve_ptr.cast::<u8>())
        .ok_or(FastQueueError::InvalidConfig("null reserve pointer"))?;

    let first_view = unsafe {
        MapViewOfFile3(
            mapping.mapping_handle_raw(),
            process,
            reserve_ptr.as_ptr().cast(),
            layout.header_bytes as u64,
            layout.queue_bytes,
            MEM_REPLACE_PLACEHOLDER,
            PAGE_READWRITE,
            std::ptr::null_mut(),
            0,
        )
    };
    if first_view.Value.is_null() {
        unsafe {
            VirtualFree(reserve_ptr.as_ptr().cast(), 0, MEM_RELEASE);
        }
        return Err(FastQueueError::os(
            "MapViewOfFile3(first double-map view)",
            std::io::Error::last_os_error(),
        ));
    }

    let second_addr = unsafe { reserve_ptr.as_ptr().add(layout.queue_bytes) };
    let second_view = unsafe {
        MapViewOfFile3(
            mapping.mapping_handle_raw(),
            process,
            second_addr.cast(),
            layout.header_bytes as u64,
            layout.queue_bytes,
            MEM_REPLACE_PLACEHOLDER,
            PAGE_READWRITE,
            std::ptr::null_mut(),
            0,
        )
    };
    if second_view.Value.is_null() {
        unsafe {
            UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                Value: first_view.Value,
            });
            VirtualFree(reserve_ptr.as_ptr().cast(), 0, MEM_RELEASE);
        }
        return Err(FastQueueError::os(
            "MapViewOfFile3(second double-map view)",
            std::io::Error::last_os_error(),
        ));
    }

    mapping.double_mapped = true;
    mapping.double_reserve_base = Some(reserve_ptr);
    mapping.double_first_view = NonNull::new(first_view.Value.cast::<u8>());
    mapping.double_second_view = NonNull::new(second_view.Value.cast::<u8>());
    mapping.buffer_base = NonNull::new(first_view.Value.cast::<u8>()).ok_or(
        FastQueueError::InvalidConfig("null first double-map pointer"),
    )?;

    Ok(())
}

#[cfg(windows)]
#[inline(always)]
pub(super) fn split_u64(value: u64) -> (u32, u32) {
    ((value >> 32) as u32, value as u32)
}

#[cfg(windows)]
impl Drop for SharedMapping {
    fn drop(&mut self) {
        use windows_sys::Win32::System::Memory::{UnmapViewOfFile, MEMORY_MAPPED_VIEW_ADDRESS};

        self.release_windows_double_region();
        unsafe {
            UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                Value: self.header_base.as_ptr().cast(),
            });
        }
    }
}

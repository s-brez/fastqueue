use super::*;

#[cfg(unix)]
pub(super) fn create_unix(layout: &QueueLayout) -> Result<SharedMapping, FastQueueError> {
    let fd = create_memfd()?;

    let trunc_rc = unsafe { libc::ftruncate(fd.as_raw_fd(), layout.map_bytes as libc::off_t) };
    if trunc_rc != 0 {
        return Err(FastQueueError::os(
            "ftruncate(map_bytes)",
            std::io::Error::last_os_error(),
        ));
    }

    let header_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            layout.map_bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd.as_raw_fd(),
            0,
        )
    };
    if header_ptr == libc::MAP_FAILED {
        return Err(FastQueueError::os(
            "mmap(header view)",
            std::io::Error::last_os_error(),
        ));
    }

    // Freshly mapped region is treated as initialized bytes; memset defensively.
    unsafe {
        core::ptr::write_bytes(header_ptr.cast::<u8>(), 0u8, layout.map_bytes);
    }

    let header_base = NonNull::new(header_ptr.cast::<u8>())
        .ok_or(FastQueueError::InvalidConfig("null header mapping pointer"))?;
    let buffer_ptr = unsafe { header_base.as_ptr().add(layout.header_bytes) };
    let buffer_base = NonNull::new(buffer_ptr)
        .ok_or(FastQueueError::InvalidConfig("null buffer mapping pointer"))?;

    let mapping = SharedMapping {
        header_base,
        buffer_base,
        map_len: layout.map_bytes,
        double_mapped: false,
        participant_rw: true,
        fd,
        producer_lease_fd: Mutex::new(None),
        header_map_len: layout.map_bytes,
        double_region: None,
        double_region_len: 0,
    };

    Ok(mapping)
}

#[cfg(unix)]
pub(super) fn attach_unix(handle: AttachHandle) -> Result<SharedMapping, FastQueueError> {
    let (fd, mapping_len) = match handle {
        AttachHandle::UnixFd { fd, mapping_len } => (fd, mapping_len),
    };

    validate_attach_fd_unix(fd.as_raw_fd(), mapping_len)?;

    let header_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            mapping_len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd.as_raw_fd(),
            0,
        )
    };
    if header_ptr == libc::MAP_FAILED {
        return Err(FastQueueError::os(
            "mmap(attach header view)",
            std::io::Error::last_os_error(),
        ));
    }

    let header_base = NonNull::new(header_ptr.cast::<u8>())
        .ok_or(FastQueueError::InvalidConfig("null attach header pointer"))?;

    Ok(SharedMapping {
        header_base,
        buffer_base: header_base,
        map_len: mapping_len,
        double_mapped: false,
        participant_rw: true,
        fd,
        producer_lease_fd: Mutex::new(None),
        header_map_len: mapping_len,
        double_region: None,
        double_region_len: 0,
    })
}

#[cfg(unix)]
pub(super) fn validate_attach_fd_unix(fd: RawFd, mapping_len: usize) -> Result<(), FastQueueError> {
    if mapping_len == 0 {
        return Err(FastQueueError::InvalidConfig(
            "attach mapping_len must be non-zero",
        ));
    }

    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut stat) } != 0 {
        return Err(FastQueueError::os(
            "fstat(explicit attach fd)",
            std::io::Error::last_os_error(),
        ));
    }
    if stat.st_size <= 0 {
        return Err(FastQueueError::InvalidConfig(
            "explicit attach fd has empty backing",
        ));
    }
    let backing_len = usize::try_from(stat.st_size).map_err(|_| {
        FastQueueError::InvalidConfig("explicit attach fd backing size out of range")
    })?;
    if mapping_len > backing_len {
        return Err(FastQueueError::InvalidConfig(
            "attach mapping_len exceeds explicit fd backing size",
        ));
    }

    #[cfg(target_os = "linux")]
    validate_linux_memfd(fd)?;

    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_linux_memfd(fd: RawFd) -> Result<(), FastQueueError> {
    let path = format!("/proc/self/fd/{fd}");
    let target = std::fs::read_link(path)
        .map_err(|err| FastQueueError::os("read_link(/proc/self/fd/<fd>)", err))?;
    let target = target.to_string_lossy();
    if target.starts_with("/memfd:") || target.starts_with("memfd:") {
        Ok(())
    } else {
        Err(FastQueueError::InvalidConfig(
            "explicit attach fd is not memfd-backed",
        ))
    }
}

#[cfg(unix)]
pub(super) fn ensure_double_mapping_unix(
    mapping: &mut SharedMapping,
    layout: &QueueLayout,
) -> Result<(), FastQueueError> {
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

    let reserve_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            reserve_len,
            libc::PROT_NONE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if reserve_ptr == libc::MAP_FAILED {
        return Err(FastQueueError::os(
            "mmap(PROT_NONE reserve for double map)",
            std::io::Error::last_os_error(),
        ));
    }

    let first = unsafe {
        libc::mmap(
            reserve_ptr,
            layout.queue_bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED | libc::MAP_FIXED,
            mapping.fd.as_raw_fd(),
            layout.header_bytes as libc::off_t,
        )
    };
    if first == libc::MAP_FAILED {
        unsafe {
            libc::munmap(reserve_ptr, reserve_len);
        }
        return Err(FastQueueError::os(
            "mmap(first double-map view)",
            std::io::Error::last_os_error(),
        ));
    }

    let second_addr =
        unsafe { (reserve_ptr as *mut u8).add(layout.queue_bytes) as *mut libc::c_void };
    let second = unsafe {
        libc::mmap(
            second_addr,
            layout.queue_bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED | libc::MAP_FIXED,
            mapping.fd.as_raw_fd(),
            layout.header_bytes as libc::off_t,
        )
    };
    if second == libc::MAP_FAILED {
        unsafe {
            libc::munmap(reserve_ptr, reserve_len);
        }
        return Err(FastQueueError::os(
            "mmap(second double-map view)",
            std::io::Error::last_os_error(),
        ));
    }

    mapping.double_mapped = true;
    mapping.double_region = NonNull::new(reserve_ptr.cast::<u8>());
    mapping.double_region_len = reserve_len;
    mapping.buffer_base = NonNull::new(first.cast::<u8>()).ok_or(FastQueueError::InvalidConfig(
        "null first double-map pointer",
    ))?;

    Ok(())
}

#[cfg(unix)]
pub(super) fn export_handle_unix(mapping: &SharedMapping) -> Result<AttachHandle, FastQueueError> {
    let export_fd = unsafe { libc::fcntl(mapping.fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if export_fd < 0 {
        return Err(FastQueueError::os(
            "fcntl(F_DUPFD_CLOEXEC) for export",
            std::io::Error::last_os_error(),
        ));
    }

    let flags = unsafe { libc::fcntl(export_fd, libc::F_GETFD) };
    if flags < 0 {
        unsafe {
            libc::close(export_fd);
        }
        return Err(FastQueueError::os(
            "fcntl(F_GETFD)",
            std::io::Error::last_os_error(),
        ));
    }

    let clear_cloexec = flags & !libc::FD_CLOEXEC;
    if unsafe { libc::fcntl(export_fd, libc::F_SETFD, clear_cloexec) } != 0 {
        unsafe {
            libc::close(export_fd);
        }
        return Err(FastQueueError::os(
            "fcntl(F_SETFD, clear FD_CLOEXEC)",
            std::io::Error::last_os_error(),
        ));
    }

    Ok(AttachHandle::UnixFd {
        // SAFETY: `F_DUPFD_CLOEXEC` returned an owned fd.
        fd: unsafe { OwnedFd::from_raw_fd(export_fd) },
        mapping_len: mapping.map_len,
    })
}

#[cfg(unix)]
pub(super) fn acquire_producer_lease_unix(mapping: &SharedMapping) -> Result<(), FastQueueError> {
    let lease_fd = open_independent_lease_fd(mapping.fd.as_raw_fd())?;
    let mut lock = producer_lease_flock(libc::F_WRLCK as libc::c_short);
    let rc = unsafe { libc::fcntl(lease_fd.as_raw_fd(), libc::F_OFD_SETLK, &mut lock) };
    if rc == 0 {
        let mut guard = producer_lease_fd_guard(mapping);
        *guard = Some(lease_fd);
        return Ok(());
    }

    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(code) if code == libc::EACCES || code == libc::EAGAIN => {
            Err(FastQueueError::ProducerAlreadyAttached)
        }
        _ => Err(FastQueueError::os("fcntl(F_OFD_SETLK producer lease)", err)),
    }
}

#[cfg(unix)]
pub(super) fn release_producer_lease_unix(mapping: &SharedMapping) {
    let Some(lease_fd) = producer_lease_fd_guard(mapping).take() else {
        return;
    };
    let mut lock = producer_lease_flock(libc::F_UNLCK as libc::c_short);
    let _ = unsafe { libc::fcntl(lease_fd.as_raw_fd(), libc::F_OFD_SETLK, &mut lock) };
}

#[cfg(unix)]
pub(super) fn producer_lease_fd_guard(
    mapping: &SharedMapping,
) -> std::sync::MutexGuard<'_, Option<OwnedFd>> {
    mapping
        .producer_lease_fd
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(unix)]
pub(super) fn open_independent_lease_fd(fd: RawFd) -> Result<OwnedFd, FastQueueError> {
    let proc_fd_path = std::ffi::CString::new(format!("/proc/self/fd/{fd}"))
        .map_err(|_| FastQueueError::InvalidConfig("invalid producer lease fd path"))?;
    let lease_fd = unsafe { libc::open(proc_fd_path.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if lease_fd < 0 {
        return Err(FastQueueError::os(
            "open(/proc/self/fd/<fd>) for producer lease",
            std::io::Error::last_os_error(),
        ));
    }
    // SAFETY: `open` returned an owned fd used only for the producer lease.
    Ok(unsafe { OwnedFd::from_raw_fd(lease_fd) })
}

#[cfg(unix)]
pub(super) fn producer_lease_flock(lock_type: libc::c_short) -> libc::flock {
    let mut lock: libc::flock = unsafe { std::mem::zeroed() };
    lock.l_type = lock_type;
    lock.l_whence = libc::SEEK_SET as libc::c_short;
    lock.l_start = 0;
    lock.l_len = 1;
    lock
}

#[cfg(unix)]
pub(super) fn mapping_identity_unix(mapping: &SharedMapping) -> Result<u64, FastQueueError> {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(mapping.fd.as_raw_fd(), &mut stat) } != 0 {
        return Err(FastQueueError::os(
            "fstat(producer lease identity)",
            std::io::Error::last_os_error(),
        ));
    }
    #[cfg(target_os = "linux")]
    let (dev, ino) = (stat.st_dev, stat.st_ino);
    #[cfg(not(target_os = "linux"))]
    let (dev, ino) = (stat.st_dev as u64, stat.st_ino as u64);
    let mixed = dev.rotate_left(32) ^ ino;
    Ok(if mixed == 0 { 1 } else { mixed })
}

#[cfg(unix)]
pub(super) fn create_memfd() -> Result<OwnedFd, FastQueueError> {
    let name = b"fastqueue\0";
    #[allow(clippy::cast_possible_wrap)]
    let fd =
        unsafe { libc::syscall(libc::SYS_memfd_create, name.as_ptr(), libc::MFD_CLOEXEC) } as i32;
    if fd < 0 {
        return Err(FastQueueError::os(
            "memfd_create",
            std::io::Error::last_os_error(),
        ));
    }

    // SAFETY: memfd_create returns a fresh owned descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(unix)]
impl Drop for SharedMapping {
    fn drop(&mut self) {
        self.release_unix_double_region();
        unsafe {
            libc::munmap(
                self.header_base.as_ptr().cast::<libc::c_void>(),
                self.header_map_len,
            );
        }
    }
}

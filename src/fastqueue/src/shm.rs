#![allow(unsafe_code)]

//! UI-001: shared-memory mapping backend and explicit-handle attach contract.

use std::ptr::NonNull;
use std::sync::atomic::AtomicU64;
#[cfg(unix)]
use std::sync::Mutex;

use crate::abi::{QueueLayout, READ_COUNTER_OFFSET, WRITE_COUNTER_OFFSET};
use crate::error::FastQueueError;

#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawHandle, FromRawHandle, IntoRawHandle, OwnedHandle, RawHandle};

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
use unix::*;
#[cfg(windows)]
use windows::*;

/// Explicit attach handle.
#[derive(Debug)]
pub enum AttachHandle {
    /// Unix explicit memfd-based file descriptor.
    #[cfg(unix)]
    UnixFd {
        /// Explicit memfd file descriptor.
        fd: OwnedFd,
        /// Mapping length in bytes.
        mapping_len: usize,
    },
    /// Windows explicit duplicated/inherited mapping handle.
    #[cfg(windows)]
    WindowsHandle {
        /// Explicit owned mapping handle.
        handle: OwnedHandle,
        /// Explicit owned producer-lease mutex handle.
        producer_mutex: OwnedHandle,
        /// Mapping length in bytes.
        mapping_len: usize,
    },
}

#[cfg(unix)]
impl AttachHandle {
    /// Creates a Unix explicit handle from raw parts.
    ///
    /// # Safety
    /// Caller guarantees `fd` is a valid owned descriptor for a FastQueue memfd.
    pub unsafe fn from_raw_fd(fd: RawFd, mapping_len: usize) -> Self {
        Self::UnixFd {
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
            mapping_len,
        }
    }

    /// Consumes the handle into raw `(fd, mapping_len)` for explicit process handoff.
    pub fn into_raw_parts(self) -> (RawFd, usize) {
        match self {
            Self::UnixFd { fd, mapping_len } => (fd.into_raw_fd(), mapping_len),
        }
    }

    /// Returns mapping length declared by this handle.
    pub fn mapping_len(&self) -> usize {
        match self {
            Self::UnixFd { mapping_len, .. } => *mapping_len,
        }
    }
}

#[cfg(windows)]
impl AttachHandle {
    /// Creates a Windows explicit handle from raw parts.
    ///
    /// # Safety
    /// Caller guarantees `mapping_raw` and `producer_mutex_raw` are valid owned handles.
    pub unsafe fn from_raw_handle(
        mapping_raw: RawHandle,
        producer_mutex_raw: RawHandle,
        mapping_len: usize,
    ) -> Self {
        Self::WindowsHandle {
            handle: unsafe { OwnedHandle::from_raw_handle(mapping_raw) },
            producer_mutex: unsafe { OwnedHandle::from_raw_handle(producer_mutex_raw) },
            mapping_len,
        }
    }

    /// Consumes the handle into raw `(mapping_handle, producer_mutex_handle, mapping_len)`.
    pub fn into_raw_parts(self) -> (RawHandle, RawHandle, usize) {
        match self {
            Self::WindowsHandle {
                handle,
                producer_mutex,
                mapping_len,
            } => (
                handle.into_raw_handle(),
                producer_mutex.into_raw_handle(),
                mapping_len,
            ),
        }
    }

    /// Returns mapping length declared by this handle.
    pub fn mapping_len(&self) -> usize {
        match self {
            Self::WindowsHandle { mapping_len, .. } => *mapping_len,
        }
    }
}

/// Shared mapping with optional double-mapped buffer region.
pub(crate) struct SharedMapping {
    pub(crate) header_base: NonNull<u8>,
    pub(crate) buffer_base: NonNull<u8>,
    pub(crate) map_len: usize,
    pub(crate) double_mapped: bool,
    pub(crate) participant_rw: bool,

    #[cfg(unix)]
    fd: OwnedFd,
    #[cfg(unix)]
    producer_lease_fd: Mutex<Option<OwnedFd>>,
    #[cfg(unix)]
    header_map_len: usize,
    #[cfg(unix)]
    double_region: Option<NonNull<u8>>,
    #[cfg(unix)]
    double_region_len: usize,

    #[cfg(windows)]
    mapping_handle: OwnedHandle,
    #[cfg(windows)]
    producer_mutex: OwnedHandle,
    #[cfg(windows)]
    double_first_view: Option<NonNull<u8>>,
    #[cfg(windows)]
    double_second_view: Option<NonNull<u8>>,
    #[cfg(windows)]
    double_reserve_base: Option<NonNull<u8>>,
}

// SAFETY: `SharedMapping` owns the mapping lifetime and exposes access through
// synchronized atomics/copy routines. Raw pointers are stable for the mapping
// lifetime and never deallocated while shared references exist.
unsafe impl Send for SharedMapping {}
// SAFETY: shared access is permitted because mutability of shared counters uses
// atomics and payload access synchronization follows FastQueue contracts.
unsafe impl Sync for SharedMapping {}

impl SharedMapping {
    /// Returns platform mapping granularity.
    pub(crate) fn mapping_granularity() -> Result<usize, FastQueueError> {
        #[cfg(unix)]
        {
            let v = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if v <= 0 {
                return Err(FastQueueError::InvalidConfig(
                    "sysconf(_SC_PAGESIZE) failed",
                ));
            }
            Ok(v as usize)
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::SystemInformation::{GetSystemInfo, SYSTEM_INFO};

            // SAFETY: zero-init is valid for SYSTEM_INFO and GetSystemInfo writes all fields.
            let mut info: SYSTEM_INFO = unsafe { std::mem::zeroed() };
            unsafe { GetSystemInfo(&mut info) };
            Ok(info.dwAllocationGranularity as usize)
        }
    }

    pub(crate) fn create(layout: &QueueLayout) -> Result<Self, FastQueueError> {
        #[cfg(unix)]
        {
            create_unix(layout)
        }
        #[cfg(windows)]
        {
            create_windows(layout)
        }
    }

    pub(crate) fn attach(handle: AttachHandle) -> Result<Self, FastQueueError> {
        #[cfg(unix)]
        {
            attach_unix(handle)
        }
        #[cfg(windows)]
        {
            attach_windows(handle)
        }
    }

    pub(crate) fn export_handle(&self) -> Result<AttachHandle, FastQueueError> {
        #[cfg(unix)]
        {
            export_handle_unix(self)
        }
        #[cfg(windows)]
        {
            export_handle_windows(self)
        }
    }

    pub(crate) fn ensure_double_mapping(
        &mut self,
        layout: &QueueLayout,
    ) -> Result<(), FastQueueError> {
        #[cfg(unix)]
        {
            match ensure_double_mapping_unix(self, layout) {
                Ok(()) => Ok(()),
                Err(err) if layout.double_map_required => Err(err),
                Err(_) => self.reset_single_mapping(layout.header_bytes),
            }
        }
        #[cfg(windows)]
        {
            match ensure_double_mapping_windows(self, layout) {
                Ok(()) => Ok(()),
                Err(err) if layout.double_map_required => Err(err),
                Err(_) => self.reset_single_mapping(layout.header_bytes),
            }
        }
    }

    #[inline(always)]
    fn reset_single_mapping(&mut self, header_bytes: usize) -> Result<(), FastQueueError> {
        #[cfg(unix)]
        self.release_unix_double_region();
        #[cfg(windows)]
        self.release_windows_double_region();

        self.double_mapped = false;
        self.buffer_base = NonNull::new(unsafe { self.header_base.as_ptr().add(header_bytes) })
            .ok_or(FastQueueError::InvalidConfig(
                "null single-map buffer pointer",
            ))?;
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn header_base_ptr(&self) -> *mut u8 {
        self.header_base.as_ptr()
    }

    #[inline(always)]
    pub(crate) fn buffer_base_ptr(&self, header_bytes: usize) -> *mut u8 {
        if self.double_mapped {
            self.buffer_base.as_ptr()
        } else {
            unsafe { self.header_base.as_ptr().add(header_bytes) }
        }
    }

    #[inline(always)]
    pub(crate) fn ptr_for_offset(&self, header_bytes: usize, offset: usize) -> *mut u8 {
        unsafe { self.buffer_base_ptr(header_bytes).add(offset) }
    }

    #[inline(always)]
    pub(crate) fn read_counter(&self) -> &AtomicU64 {
        let ptr = unsafe { self.header_base.as_ptr().add(READ_COUNTER_OFFSET) as *const AtomicU64 };
        unsafe { &*ptr }
    }

    #[inline(always)]
    pub(crate) fn write_counter(&self) -> &AtomicU64 {
        let ptr =
            unsafe { self.header_base.as_ptr().add(WRITE_COUNTER_OFFSET) as *const AtomicU64 };
        unsafe { &*ptr }
    }

    pub(crate) fn acquire_producer_lease(&self) -> Result<(), FastQueueError> {
        #[cfg(unix)]
        {
            acquire_producer_lease_unix(self)
        }
        #[cfg(windows)]
        {
            acquire_producer_lease_windows(self)
        }
    }

    pub(crate) fn release_producer_lease(&self) {
        #[cfg(unix)]
        {
            release_producer_lease_unix(self);
        }
        #[cfg(windows)]
        {
            release_producer_lease_windows(self);
        }
    }

    pub(crate) fn mapping_identity(&self) -> Result<u64, FastQueueError> {
        #[cfg(unix)]
        {
            mapping_identity_unix(self)
        }
        #[cfg(windows)]
        {
            Ok(self.mapping_handle.as_raw_handle() as usize as u64)
        }
    }

    #[cfg(windows)]
    #[inline(always)]
    fn mapping_handle_raw(&self) -> windows_sys::Win32::Foundation::HANDLE {
        self.mapping_handle.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE
    }

    #[cfg(windows)]
    #[inline(always)]
    fn producer_mutex_raw(&self) -> windows_sys::Win32::Foundation::HANDLE {
        self.producer_mutex.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE
    }

    #[cfg(unix)]
    #[inline(always)]
    fn release_unix_double_region(&mut self) {
        if let Some(region) = self.double_region.take() {
            unsafe {
                libc::munmap(
                    region.as_ptr().cast::<libc::c_void>(),
                    self.double_region_len,
                );
            }
            self.double_region_len = 0;
        }
    }

    #[cfg(windows)]
    #[inline(always)]
    fn release_windows_double_region(&mut self) {
        use windows_sys::Win32::System::Memory::{
            UnmapViewOfFile, VirtualFree, MEMORY_MAPPED_VIEW_ADDRESS, MEM_RELEASE,
        };

        if let Some(second) = self.double_second_view.take() {
            unsafe {
                UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                    Value: second.as_ptr().cast(),
                });
            }
        }
        if let Some(first) = self.double_first_view.take() {
            unsafe {
                UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                    Value: first.as_ptr().cast(),
                });
            }
        }
        if let Some(reserve) = self.double_reserve_base.take() {
            unsafe {
                VirtualFree(reserve.as_ptr().cast(), 0, MEM_RELEASE);
            }
        }
    }
}

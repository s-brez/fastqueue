# UI-001 fastqueue shm

Purpose
- Own shared-memory lifecycle for FastQueue mappings.
- Provide explicit-handle attach/export and optional double-mapped buffer view.

File scope
- `src/fastqueue/src/shm/{unix.rs,windows.rs}`

Unsafe operations
- `memfd_create`/`ftruncate`/`mmap`/`munmap`/`dup`/`fcntl` FFI on Unix.
- Raw pointer arithmetic from mapping base to counters/buffer views.
- `OwnedFd::from_raw_fd` ownership transfer for explicit handles.

Safety contract
- Mapping base is valid for the declared mapping length for the full `SharedMapping` lifetime.
- Counter pointers are derived only at fixed ABI offsets (`READ_COUNTER_OFFSET`, `WRITE_COUNTER_OFFSET`).
- Participant mappings are always read-write where atomics are accessed.
- Double mapping is enabled only after setup-time eligibility checks:
  - `header_bytes % mapping_granularity == 0`
  - `queue_bytes % mapping_granularity == 0`
- If double mapping fails and is not required, fallback is single mapping; if required, fail closed.
- Explicit-handle contract is enforced (`AttachHandle` required; implicit discovery unavailable).

Preconditions
- Handle/FD passed to attach must be explicit and valid.
- Mapping length in handle must be >= `header_bytes + queue_bytes`.

Invariants
- `buffer_base` points to first view of the ring (single map) or first view of contiguous `2N` buffer reservation (double map).
- `SharedMapping` unmaps all owned virtual regions on drop.
- No pointer escapes beyond mapping lifetime.

Failure handling
- Any OS call failure returns `FastQueueError::Os` (or `DoubleMappingRequired` when mandated).
- Attach/setup validation failures are fail-closed with typed errors.

Testing and audit
- `src/fastqueue/tests/double_map.rs::double_map_invariants`
- `src/fastqueue/tests/mapping.rs::participants_rw_mapping_required`
- `src/fastqueue/tests/fastqueue/ipc_attach.rs::cross_process_explicit_handle_required`
- `src/fastqueue/tests/fastqueue/ipc_attach.rs::mapping_len_too_small_rejected`

Unsafe creep guard
- `#![deny(unsafe_code)]` at crate root; `#![allow(unsafe_code)]` only in this module for mapping/FFI boundary.

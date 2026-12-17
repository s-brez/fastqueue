# UI-003 fastqueue pointer arithmetic

Purpose
- Keep consumer hot-path pointer math localized while preserving Rust UB constraints.

File scope
- `src/fastqueue/src/consumer/{state.rs,read_impl.rs,copy_impl.rs,copy_ring.rs}`

Unsafe operations
- Ring-buffer payload copy entry points use raw pointers from queue offsets.
- Pointer ordering fence before post-copy overflow re-check.

Safety contract
- Cursor-to-offset conversion is always bounded to `[0, queue_bytes)`.
- Payload copies are performed only after validating:
  - `payload_len <= max_payload_bytes`
  - `record_stride_bytes <= queue_bytes`
  - `start_cursor + record_stride_bytes <= committed_snapshot`
- Overflow checks use `write_counter - start_cursor > queue_bytes` (pre and post copy).
- On `Overflow`, `OverflowAfter`, or `InvalidSize`, Strategy-A resync is mandatory before returning.

Preconditions
- Queue layout is validated at create/attach.
- Shared counter pointers are valid and read-write mapped.

Invariants
- `OutputTooSmall` never advances cursors and never increments loss counters.
- `overflow_total` increments for both pre-copy and post-copy overflow.
- `invalid_size_total` increments for invalid-size path only.
- Consumer cached config (`queue_bytes`, alignment, max payload) is attach-time local state.

Failure handling
- Slow/error paths are out-of-line (`#[cold] #[inline(never)]`) and allocation/syscall free.

Testing and audit
- `src/fastqueue/tests/attach.rs::explicit_cursor_validation_resync`
- `src/fastqueue/tests/invalid_len.rs::committed_fit_validation_resync`
- `src/fastqueue/tests/invalid_len.rs::output_too_small_cursor_stability`
- `src/fastqueue/tests/hot_path.rs::non_counter_config_cached_local_state`
- `src/fastqueue/tests/fastqueue/concurrency.rs::cached_non_counter_config_not_reloaded_from_header`

Unsafe creep guard
- `#![deny(unsafe_code)]` at crate root; `#![allow(unsafe_code)]` only in this module for bounded pointer/copy boundary.

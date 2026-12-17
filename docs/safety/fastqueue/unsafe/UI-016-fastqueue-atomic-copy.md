# UI-016 fastqueue atomic copy

Purpose
- Enforce overwrite-safe fixed-width copy behavior in overwrite-permitted builds.

File scope
- `src/fastqueue/src/atomic_copy.rs`

Unsafe operations
- Cast raw byte pointers to `AtomicU32` pointers for header/payload transfers.
- Tail-word handling using full-width `AtomicU32` load/store.
- Raw pointer reads/writes for no-overwrite backend primitives.

Safety contract
- Overwrite-permitted backend uses only `AtomicU32` accesses for payload bytes (no `AtomicU8` payload operations).
- Producer and consumer use identical width (`u32`) and ordering (`Relaxed`) in overwrite-permitted mode.
- Tail handling always uses full-word atomic transfer and copies only valid bytes out.
- Header `payload_len` field is transferred as one `AtomicU32` in overwrite-permitted mode.

Preconditions
- Record pointers and payload pointers are 4-byte aligned per ABI layout constraints.
- Copy regions are bounded by validated payload length/segment boundaries.

Invariants
- Backend selection is compile-time only (`overwrite_permitted` default; optional `no_overwrite`).
- Hot path contains no runtime backend switching branch.

Failure handling
- If target atomic capability contract is not met, setup fails closed (`AtomicU64NotLockFree` / `AtomicU32NotLockFree`).

Testing and audit
- `src/fastqueue/tests/atomic_copy.rs::overwrite_safe_enforced`
- `src/fastqueue/tests/atomic_copy.rs::backend_compile_time_enforced`
- `src/fastqueue/tests/ring_addressing.rs::single_map_split_copy_required`
- `src/fastqueue/tests/fastqueue_prop.rs::single_map_wrap_split_copy`

Unsafe creep guard
- `#![deny(unsafe_code)]` at crate root; `#![allow(unsafe_code)]` only in this module for atomic-copy raw-pointer boundary.

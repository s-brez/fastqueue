# UI-002 fastqueue unaligned

Purpose
- Provide safe header/record field access for byte-addressed shared memory.
- Centralize payload split-segmentation logic for single-map wrap handling.

File scope
- `src/fastqueue/src/record.rs`

Unsafe operations
- `ptr::read_unaligned` / `ptr::write_unaligned` for ABI header fields.
- Pointer arithmetic from `buffer_base + record_offset` for record header access.

Safety contract
- Header reads/writes are bounded to validated mapping lengths.
- Record header access uses offsets derived from validated cursors.
- `payload_len` remains untrusted until consumer-side validation (`max_payload`, stride, committed-fit).
- No long-lived typed references are created into shared ring memory.

Preconditions
- Caller provides mapping/ring pointers owned by active `SharedMapping`.
- Caller validates cursor/ring offset before invoking data movement.

Invariants
- `payload_segments` returns either one bounded segment or two bounded segments that partition the payload exactly.
- Header prefix fields are encoded/decoded little-endian at fixed offsets.

Failure handling
- Invalid header/record semantics are surfaced as typed errors (`InvalidSize`, header validation failures) and trigger Strategy-A resync where required.

Testing and audit
- `src/fastqueue/tests/unaligned.rs::safe_len_access`
- `src/fastqueue/tests/invalid_len.rs::invalid_len_resync`
- `src/fastqueue/tests/fastqueue_prop.rs::payload_len_overflow_guard_resync`

Unsafe creep guard
- `#![deny(unsafe_code)]` at crate root; `#![allow(unsafe_code)]` only in this module for unaligned/byte-pointer helpers.

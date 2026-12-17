# UI-006 CRC32C during payload copying

The implementation lives in `src/fastqueue/src/atomic_copy.rs` and `src/fastqueue/src/consumer/`.

The caller checks record bounds, destination size and four-byte source offset alignment before copying.
Source and destination must never overlap. Keep the copier within the lifetime of the current record.
The observer must extend the checksum over exactly the copied destination bytes in order.
It must leave observed bytes unchanged. Discard the provisional output if the post-copy overwrite check fails.

The caller retains responsibility for CPU feature checks, any portable fallback and required store fences.
The copy path must stay allocation-free and syscall-free and preserve the existing atomic access widths.

The aligned observation and CRC32C tests in `src/fastqueue/tests/api.rs` check the destination bytes.

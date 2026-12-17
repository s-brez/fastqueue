# FastQueue

A Rust interpretation of David Gross’s FastQueue.

[Examples](src/fastqueue/examples) - [(Un)safety notes](docs/safety/fastqueue/unsafe)

## Credits

- David Gross, [When Nanoseconds Matter](https://github.com/CppCon/CppCon2024/blob/main/Presentations/When_Nanoseconds_Matter.pdf), CppCon 2024
- [The Rust Performance Book](https://nnethercote.github.io/perf-book/)
- ISO C++ proposal P1478R5, [Byte-wise atomic memcpy](https://www.open-std.org/jtc1/sc22/wg21/docs/papers/2020/p1478r5.html)
- [Crossbeam](https://github.com/crossbeam-rs/crossbeam) and [atomic-memcpy](https://github.com/taiki-e/atomic-memcpy)

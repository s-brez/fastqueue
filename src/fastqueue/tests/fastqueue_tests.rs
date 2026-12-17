// Umbrella test crate for fastqueue-domain integration tests.

#[path = "fastqueue/concurrency.rs"]
mod concurrency;
#[path = "fastqueue/ipc_attach.rs"]
mod ipc_attach;
#[path = "fastqueue/metrics.rs"]
mod metrics;
#[path = "fastqueue/overflow.rs"]
mod overflow;

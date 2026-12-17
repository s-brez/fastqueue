use fastqueue::FastQueueConfig;

pub fn base_config(queue_bytes: u32) -> FastQueueConfig {
    FastQueueConfig::new(queue_bytes)
        .with_block_alignment(8)
        .with_write_block_bytes(0)
        .with_max_payload_bytes(1024)
}

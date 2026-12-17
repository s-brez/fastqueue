//! Run with `cargo run --locked --example fanout`.
use fastqueue::{FastQueue, FastQueueConfig, ReadStatus};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let queue = FastQueue::create(FastQueueConfig::new(8 * 1024))?;
    let mut writer = queue.producer()?;

    // Consumers start at the current tail. Attach both before publishing.
    let mut quotes = queue.consumer("quotes");
    let mut recorder = queue.consumer("recorder");
    writer.write(b"bid 101")?;

    let mut buf = [0; 32];
    for reader in [&mut quotes, &mut recorder] {
        let ReadStatus::Record { len } = reader.try_read_status(&mut buf)? else {
            panic!("expected the published quote");
        };
        assert_eq!(&buf[..len], b"bid 101");
        assert_eq!(reader.try_read_status(&mut buf)?, ReadStatus::NoData);
    }
    println!("Both consumers read the same quote independently.");
    Ok(())
}

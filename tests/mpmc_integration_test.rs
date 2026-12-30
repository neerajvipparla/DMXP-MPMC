mod common;

use common::isolated_default_region;
use dmxp_mpmc::Core::alloc::SharedMemoryAllocator;
use dmxp_mpmc::Core::region::Region;
use std::io;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

// Test lock to prevent parallel test execution
static TEST_LOCK: parking_lot::Mutex<()> = parking_lot::const_mutex(());

#[test]
fn test_mpmc_integration() -> io::Result<()> {
    let _guard = TEST_LOCK.lock();

    let region = isolated_default_region();

    // Number of messages to send
    const NUM_MESSAGES: usize = 1000;

    // Otherwise `cargo run` may compile them first, and the consumer could start as early as
    // the producer. It gives up if the region doesn't exist yet.
    let built = Command::new("cargo")
        .args(["build", "--example", "producer", "--example", "consumer"])
        .status()?;
    assert!(built.success());

    // Start producer process FIRST (it creates the shared memory)
    let producer = Command::new("cargo")
        .env("DMXP_REGION", &region.0)
        .arg("run")
        .arg("--example")
        .arg("producer")
        .arg("1")
        .arg(NUM_MESSAGES.to_string())
        .arg("--auto-exit")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    // The consumer gives up if there is no channel yet. The first start of a new program can
    // take a second or more on macOS.
    let deadline = Instant::now() + Duration::from_secs(30);
    let has_channel = || {
        let region = Region::attach(&region.0).ok()?;
        let channels = SharedMemoryAllocator::from_region(region).list_channels().ok()?;
        (!channels.is_empty()).then_some(())
    };
    while has_channel().is_none() {
        assert!(Instant::now() < deadline, "the producer didn't create its channel");
        thread::sleep(Duration::from_millis(20));
    }

    // Start consumer process (it attaches to existing shared memory)
    let consumer = Command::new("cargo")
        .env("DMXP_REGION", &region.0)
        .arg("run")
        .arg("--example")
        .arg("consumer")
        .arg("1")
        .arg(NUM_MESSAGES.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    // Wait for consumer to finish first (it should receive all messages)
    let consumer_output = consumer.wait_with_output()?;

    // Then wait for producer to finish
    let producer_output = producer.wait_with_output()?;

    // Check both succeeded
    if !producer_output.status.success() {
        eprintln!(
            "Producer stderr: {}",
            String::from_utf8_lossy(&producer_output.stderr)
        );
        panic!("Producer failed");
    }

    if !consumer_output.status.success() {
        eprintln!(
            "Consumer stderr: {}",
            String::from_utf8_lossy(&consumer_output.stderr)
        );
        panic!("Consumer failed");
    }

    // Verify consumer output
    let consumer_stdout = String::from_utf8_lossy(&consumer_output.stdout);
    assert!(
        consumer_stdout.contains("All messages received successfully"),
        "Consumer did not receive all messages: {}",
        String::from_utf8_lossy(&consumer_output.stderr)
    );

    Ok(())
}

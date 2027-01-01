//! A send that can't succeed must say why, and leave the channel usable.
mod ring_support;

use dmxp::Core::sfu::BlobStoreBuilder;
use dmxp::DmxpError;
use dmxp::MPMC::Structs::MessageMeta;
use ring_support::{chunk_count, store_name, within, Channel, HeapRing};
use serial_test::serial;
use sfb::{Config, PinnedBlobStore};
use std::io::ErrorKind;
use std::sync::Arc;

/// Bigger than one 32 MB store chunk.
const TOO_LARGE: usize = 33 * 1024 * 1024;

fn round_trip(ch: &Channel) {
    let (p, c) = (ch.producer(), ch.consumer());
    // More messages than slots, so a leaked slot would be noticed.
    for i in 0..20u32 {
        for size in [4usize, 1000, 5000] {
            let msg = vec![i as u8; size];
            p.send(&msg).unwrap();
            assert!(c.try_receive().unwrap().unwrap() == msg);
        }
    }
    assert!(c.try_receive().unwrap().is_none());
}

fn assert_too_large(err: std::io::Error) {
    match DmxpError::from_io(&err) {
        Some(DmxpError::MessageTooLarge { size, max }) => {
            assert_eq!(*size, TOO_LARGE);
            assert!(*max < TOO_LARGE);
        }
        _ => panic!("wrong error: {err:?}"),
    }
}

#[test]
#[serial]
fn oversize_send_fails_and_the_channel_still_works() {
    within(30, || {
        let ch = Channel::new(4);
        assert_too_large(ch.producer().send(vec![1; TOO_LARGE]).unwrap_err());
        round_trip(&ch);
    });
}

#[test]
#[serial]
fn batch_with_an_oversize_message_sends_nothing() {
    within(30, || {
        let ch = Channel::new(8);
        let big = vec![1; TOO_LARGE];
        let batch: [&[u8]; 4] = [b"small", &[2; 5000], &big, b"last"];
        assert_too_large(ch.producer().send_batch(&batch).unwrap_err());
        assert!(ch.consumer().try_receive().unwrap().is_none(), "all or nothing");
        round_trip(&ch);
    });
}

/// Waiting for room can't help, so "full" would make the caller retry forever.
#[test]
#[serial]
fn oversize_messages_are_too_large_even_when_the_channel_is_full() {
    within(30, || {
        let ch = Channel::new(4);
        let p = ch.producer();
        (0..4u8).for_each(|i| p.send([i]).unwrap());
        let big = vec![1; TOO_LARGE];
        assert_too_large(p.send(&big).unwrap_err());
        assert_too_large(p.send_batch(&[b"small", &big]).unwrap_err());
        // Nor does it matter that the batch has too many messages.
        assert_too_large(p.send_batch(&[b"a", b"b", b"c", b"d", &big]).unwrap_err());
        for i in 0..4u8 {
            assert_eq!(ch.consumer().try_receive().unwrap().unwrap(), [i]);
        }
        round_trip(&ch);
    });
}

#[test]
#[serial]
fn full_channel_reports_would_block() {
    within(30, || {
        let ch = Channel::new(4);
        let p = ch.producer();
        (0..3u8).for_each(|i| p.send([i]).unwrap());
        assert_eq!(p.try_send_batch(&[b"a", b"b"]).unwrap_err().kind(), ErrorKind::WouldBlock);
        p.send([3]).unwrap();
        for size in [1usize, 5000] {
            assert_eq!(p.try_send(vec![0; size]).unwrap_err().kind(), ErrorKind::WouldBlock);
        }
        // Dropping one handle says nothing about the channel.
        drop(p.clone());
        assert_eq!(p.try_send([4]).unwrap_err().kind(), ErrorKind::WouldBlock);
        // Waiting can't help a batch that is larger than the channel.
        let batch: Vec<&[u8]> = vec![b"x"; 5];
        assert_eq!(p.send_batch(&batch).unwrap_err().kind(), ErrorKind::InvalidInput);
    });
}

#[test]
fn a_full_store_is_an_error_and_uses_no_slot() {
    let chunk = 64 * 1024;
    let store = PinnedBlobStore::new_shared_with_limit(
        Config::default(),
        &store_name(),
        chunk,
        Some(1),
    );
    let ring = HeapRing::new(4, Arc::new(store.unwrap()));
    let meta = MessageMeta { overflow: 1, ..Default::default() };
    let blob = vec![9u8; chunk * 2 / 3];
    ring.enqueue(meta, &blob).unwrap();
    let err = ring.enqueue(meta, &blob).unwrap_err();
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory));
    let err = ring.enqueue_batch(&[(&meta, b"small"), (&meta, &blob)]).unwrap_err();
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory));

    assert!(ring.dequeue().unwrap().unwrap().1 == blob);
    assert!(ring.dequeue().unwrap().is_none());
    // Small messages don't need the store.
    ring.enqueue(MessageMeta::default(), b"hi").unwrap();
    assert_eq!(ring.dequeue().unwrap().unwrap().1, b"hi");
}

#[test]
fn the_ring_never_truncates_a_message() {
    let store = BlobStoreBuilder::new().with_shared_mode(&store_name(), 64 * 1024).build();
    let ring = HeapRing::new(4, store.unwrap());
    // The caller forgot the overflow flag, or set it on an empty message.
    for (overflow, size) in [(0, 1024), (0, 1025), (1, 0)] {
        let msg = vec![5u8; size];
        ring.enqueue(MessageMeta { overflow, ..Default::default() }, &msg).unwrap();
        let (meta, data) = ring.dequeue().unwrap().unwrap();
        assert!(data == msg);
        assert_eq!(meta.payload_len as usize, size);
    }
}

/// A store whose chunks are only freed when a test asks, as soon as they are read.
fn manual_store(name: &str, chunk: usize) -> Arc<PinnedBlobStore> {
    BlobStoreBuilder::new()
        .with_shared_mode(name, chunk)
        .with_decay_timeout(0)
        .with_cleanup_interval(None)
        .build()
        .unwrap()
}

#[test]
fn a_failed_batch_releases_every_payload_it_stored() {
    let chunk = 64 * 1024;
    // Each payload fills most of a chunk, so the store has room for two.
    let config = Config { decay_timeout_ms: 0, ..Config::default() };
    let store =
        PinnedBlobStore::new_shared_with_limit(config, &store_name(), chunk, Some(2)).unwrap();
    let store = Arc::new(store);
    let ring = HeapRing::new(8, store.clone());
    let meta = MessageMeta { overflow: 1, ..Default::default() };
    let (blob, huge) = (vec![1u8; chunk * 2 / 3], vec![1u8; chunk * 2]);
    for _ in 0..5 {
        // The third payload fails after two were stored.
        let err = ring.enqueue_batch(&[(&meta, &blob[..]); 3]).unwrap_err();
        assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory));
        let stats = store.shared_stats();
        assert_eq!((stats.entries > 0, stats.unacked_entries), (true, 0));
    }
    // One that can never fit is refused before anything is stored.
    let stored = store.shared_stats().total_entries;
    let err = ring.enqueue_batch(&[(&meta, &blob), (&meta, &huge)]).unwrap_err();
    assert!(matches!(DmxpError::from_io(&err), Some(DmxpError::MessageTooLarge { .. })));
    assert_eq!(store.shared_stats().total_entries, stored);

    ring.enqueue_batch(&[(&meta, &blob[..]); 2]).unwrap();
    assert!(ring.dequeue().unwrap().unwrap().1 == blob);
}

#[test]
fn losing_the_race_for_a_slot_releases_the_stored_payload() {
    within(60, || {
        const PRODUCERS: usize = 4;
        const EACH: usize = 100;
        let chunk = 64 * 1024;
        let store = manual_store(&store_name(), chunk);
        let ring = HeapRing::new(2, store.clone());
        // One chunk per payload, so every payload that isn't released keeps a chunk.
        let blob = vec![3u8; chunk * 2 / 3];
        let meta = MessageMeta { overflow: 1, ..Default::default() };
        std::thread::scope(|s| {
            for _ in 0..PRODUCERS {
                s.spawn(|| {
                    for _ in 0..EACH {
                        while ring.enqueue(meta, &blob).is_err() {
                            std::hint::spin_loop();
                        }
                    }
                });
            }
            for _ in 0..PRODUCERS * EACH {
                while ring.dequeue().unwrap().is_none() {
                    std::hint::spin_loop();
                }
            }
        });
        let freed = store.cleanup_shared();
        let left = chunk_count(&store);
        println!("{freed} chunks freed, {left} left");
        // The store writes to 8 chunks at once and may keep one in reserve for each.
        assert!(left <= 16, "{left} chunks still hold unreleased payloads ({freed} freed)");
    });
}

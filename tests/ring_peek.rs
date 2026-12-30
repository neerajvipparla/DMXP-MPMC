//! `peek` must agree with `receive` about what is ready, and never consume it.
mod ring_support;

use dmxp_mpmc::Core::sfu::BlobStoreBuilder;
use dmxp_mpmc::MPMC::Structs::MessageMeta;
use ring_support::{store_name, within, Channel, HeapRing};
use serial_test::serial;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
#[serial]
fn peek_on_an_empty_channel_returns_nothing() {
    within(10, || {
        let ch = Channel::new(8);
        assert!(ch.consumer().peek().unwrap().is_none());
    });
}

#[test]
#[serial]
fn peek_returns_the_next_message_and_leaves_it() {
    within(10, || {
        let ch = Channel::new(8);
        let (p, c) = (ch.producer(), ch.consumer());
        for size in [0usize, 5, 1024, 5000] {
            let msg = vec![size as u8; size];
            p.send(&msg).unwrap();
            for _ in 0..2 {
                let (meta, data) = c.peek().unwrap().expect("a message is ready");
                assert!(data == msg);
                assert_eq!(meta.payload_len as usize, size);
            }
            assert!(c.receive().unwrap().unwrap() == msg);
            assert!(c.peek().unwrap().is_none(), "nothing left after receiving");
        }
    });
}

#[test]
#[serial]
fn peek_works_on_a_full_channel() {
    within(10, || {
        let ch = Channel::new(4);
        let p = ch.producer();
        (0..4u8).for_each(|i| p.send([i]).unwrap());
        assert_eq!(ch.consumer().peek().unwrap().unwrap().1, [0]);
    });
}

#[test]
#[serial]
fn peek_does_not_wait_for_a_producer_that_has_not_published() {
    within(10, || {
        let ch = Channel::new(8);
        // A producer that claimed a slot and then stalled.
        ch.entry().tail.fetch_add(1, Ordering::SeqCst);
        assert!(ch.consumer().peek().unwrap().is_none());
    });
}

#[test]
#[serial]
fn peek_never_returns_a_torn_message_while_others_consume() {
    // A small ring, so slots are reused under the peekers all the time.
    fn body(seed: u64, len: usize) -> Vec<u8> {
        let mut v = vec![(seed % 251) as u8; len];
        v[..8].copy_from_slice(&seed.to_le_bytes());
        v
    }
    fn len_of(seed: u64) -> usize {
        if seed % 5 == 0 { 2000 } else { 900 }
    }
    within(60, || {
        const N: u64 = 200_000;
        let ch = Channel::new(4);
        let done = AtomicBool::new(false);
        let seen = std::thread::scope(|s| {
            s.spawn(|| {
                let p = ch.producer();
                for i in 0..N {
                    let msg = body(i, len_of(i));
                    while p.send(&msg).is_err() {
                        std::hint::spin_loop();
                    }
                }
            });
            let peekers: Vec<_> = (0..2)
                .map(|_| {
                    s.spawn(|| {
                        let c = ch.consumer();
                        let mut seen = 0u64;
                        while !done.load(Ordering::Relaxed) {
                            if let Some((meta, data)) = c.peek().expect("no message is corrupt") {
                                let seed = u64::from_le_bytes(data[..8].try_into().unwrap());
                                assert!(data == body(seed, data.len()), "torn payload");
                                assert_eq!(meta.payload_len as usize, data.len());
                                assert_eq!(data.len(), len_of(seed), "metadata of another message");
                                seen += 1;
                            }
                        }
                        seen
                    })
                })
                .collect();
            let c = ch.consumer();
            for i in 0..N {
                let msg = loop {
                    if let Some(m) = c.receive().unwrap() {
                        break m;
                    }
                    std::hint::spin_loop();
                };
                assert_eq!(msg[..8], i.to_le_bytes());
            }
            done.store(true, Ordering::Relaxed);
            peekers.into_iter().map(|h| h.join().unwrap()).sum::<u64>()
        });
        assert!(seen > 1000, "the peekers barely ran: {seen}");
    });
}

#[test]
fn peek_copes_with_large_messages_being_freed_under_it() {
    // Whoever has nothing to do yields. With fewer cores than threads, spinning would keep the
    // others from running, and this would take minutes.
    within(60, || {
        // One message per chunk, and each chunk is freed right after it is received.
        let store = BlobStoreBuilder::new()
            .with_shared_mode(&store_name(), 6000)
            .with_decay_timeout(0)
            .with_cleanup_interval(None)
            .build()
            .unwrap();
        let ring = HeapRing::new(2, store.clone());
        let meta = MessageMeta { overflow: 1, ..Default::default() };
        let done = AtomicBool::new(false);
        std::thread::scope(|s| {
            // One producer only: this store version can fail with several per chunk.
            s.spawn(|| {
                for i in 0..20_000u32 {
                    while ring.enqueue(meta, &[i as u8; 5000]).is_err() {
                        std::thread::yield_now();
                    }
                }
            });
            for _ in 0..3 {
                s.spawn(|| {
                    while !done.load(Ordering::Relaxed) {
                        if let Some((_, data)) = ring.peek().expect("no data is missing") {
                            assert!(data.len() == 5000 && data.iter().all(|b| *b == data[0]));
                        }
                        std::thread::yield_now();
                    }
                });
            }
            for i in 0..20_000u32 {
                let (_, data) = loop {
                    if let Some(m) = ring.dequeue().unwrap() {
                        break m;
                    }
                    std::thread::yield_now();
                };
                assert!(data == [i as u8; 5000]);
                store.cleanup_shared();
            }
            done.store(true, Ordering::Relaxed);
        });
    });
}

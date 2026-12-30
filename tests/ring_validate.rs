//! A damaged message costs that one message: one error, then receiving continues.
mod ring_support;

use dmxp_mpmc::DmxpError;
use dmxp_mpmc::MPMC::Buffer::Slot;
use ring_support::{within, Channel};
use serial_test::serial;
use sfb::OverflowHandle;

const CAPACITY: usize = 4;

/// Send a message, damage it in place, and check what receivers see.
fn damaged(size: usize, damage: impl Fn(&mut Slot) + Send + 'static) -> DmxpError {
    within(30, move || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        let mut error = None;
        // More rounds than slots, so a slot that isn't released would be noticed.
        for round in 0..CAPACITY as u64 * 3 {
            p.send(vec![1; size]).unwrap();
            p.send(b"next").unwrap();
            damage(unsafe { &mut *ch.slot(round * 2) });

            let specific = |e: std::io::Error| {
                assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
                DmxpError::from_io(&e).expect("a specific error").clone()
            };
            let peeked = specific(c.peek().unwrap_err());
            let received = specific(c.receive().unwrap_err());
            assert_eq!(peeked, received);
            assert_eq!(c.receive().unwrap().unwrap(), b"next", "round {round}");
            assert!(c.receive().unwrap().is_none());
            error = Some(received);
        }
        error.unwrap()
    })
}

fn edit_handle(slot: &mut Slot, edit: impl Fn(&mut OverflowHandle)) {
    let len = std::mem::size_of::<OverflowHandle>();
    let mut handle = OverflowHandle::from_bytes(&slot.payload[..len]).unwrap();
    edit(&mut handle);
    slot.payload[..len].copy_from_slice(handle.as_bytes());
}

#[test]
#[serial]
fn inline_length_larger_than_a_slot() {
    for len in [1025, u32::MAX] {
        let e = damaged(10, move |slot| slot.meta.payload_len = len);
        assert!(matches!(e, DmxpError::CorruptMessage(_)), "{e:?}");
    }
}

#[test]
#[serial]
fn large_message_with_a_bad_handle_length() {
    for len in [0, 23, 25, 1025, u32::MAX] {
        let e = damaged(5000, move |slot| slot.meta.payload_len = len);
        assert!(matches!(e, DmxpError::CorruptMessage(_)), "{len}: {e:?}");
    }
}

#[test]
#[serial]
fn large_message_whose_data_is_gone() {
    let wrong: [fn(&mut OverflowHandle); 5] = [
        |h| h.generation = h.generation.wrapping_add(1),
        |h| h.page_id = 1_000_000,
        |h| h.offset = u32::MAX,
        |h| h.size = u32::MAX,
        |h| *h = OverflowHandle::from_bytes(&[0xff; 24]).unwrap(),
    ];
    for edit in wrong {
        assert_eq!(damaged(5000, move |slot| edit_handle(slot, edit)), DmxpError::PayloadMissing);
    }
}

#[test]
#[serial]
fn blocking_and_timed_receives_report_it_too() {
    within(30, || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        for i in 0..2 {
            p.send(b"bad").unwrap();
            unsafe { (*ch.slot(i)).meta.payload_len = 5000 };
        }
        p.send(b"good").unwrap();
        assert!(c.receive_blocking().is_err());
        assert!(c.receive_timeout(std::time::Duration::from_secs(1)).is_err());
        assert_eq!(c.receive_blocking().unwrap(), b"good");
    });
}

#[test]
#[serial]
fn empty_messages_round_trip() {
    within(30, || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        p.send(b"").unwrap();
        p.send_batch(&[b"", b"x", b""]).unwrap();
        for expected in [&b""[..], b"", b"x", b""] {
            let (meta, data) = c.receive_with_meta().unwrap().unwrap();
            assert_eq!(data, expected);
            assert_eq!(meta.payload_len as usize, expected.len());
        }
        assert!(c.receive().unwrap().is_none());
    });
}

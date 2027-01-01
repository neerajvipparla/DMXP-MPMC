//! Looking at a region must tell the truth and leave no trace.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp::error::DmxpError;
use dmxp::ffi_status::{dmxp_region_reset, dmxp_status_json};
use dmxp::status::{ChannelReport, ChannelState, ChannelUse, Liveness, RegionStatus};
use dmxp::ChannelBuilder;
use dmxp::Core::region::Region;
use dmxp::Core::SharedMemory::{
    attach_shared_memory, shared_memory_size, SharedMemoryBackend,
};
use dmxp::MPMC::Buffer::layout::*;
use serial_test::serial;
use std::ffi::CString;
use std::io;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

const BUSY: i32 = -14;
const NOT_FOUND: i32 = -13;
const INCOMPATIBLE_VERSION: i32 = -11;
const INVALID_ARG: i32 = -2;

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

fn read(region: &TestRegion) -> io::Result<RegionStatus> {
    RegionStatus::read(&region.names())
}

fn channel(region: &TestRegion, number: u32) -> ChannelReport {
    let status = read(region).unwrap();
    status.channels.into_iter().find(|channel| channel.number == number).unwrap()
}

fn counts(region: &TestRegion, number: u32) -> ChannelUse {
    match channel(region, number).state {
        ChannelState::Usable(counts) => counts,
        state => panic!("{state:?}"),
    }
}

/// The region's memory, without opening the region.
fn memory(region: &TestRegion) -> Box<dyn SharedMemoryBackend> {
    let name = region.names().shm_name();
    attach_shared_memory(&name, shared_memory_size(&name).unwrap()).unwrap()
}

fn header(memory: &dyn SharedMemoryBackend) -> &mut GlobalHeader {
    // SAFETY: a region is larger than its header. The tests here change it only while no other
    // thread or process uses it.
    unsafe { &mut *memory.as_ptr().cast() }
}

fn bytes(memory: &dyn SharedMemoryBackend) -> Vec<u8> {
    // SAFETY: the whole mapping is readable, and nobody else uses the region now.
    unsafe { std::slice::from_raw_parts(memory.as_ptr(), memory.size()) }.to_vec()
}

/// The result of `dmxp_status_json` with a buffer of `len` bytes, and the text in the buffer.
fn json(region: &TestRegion, len: usize) -> (i32, String) {
    let name = CString::new(region.0.as_str()).unwrap();
    let mut buf = vec![b'#'; len + 1];
    // SAFETY: a valid string, and a buffer with room for `len` bytes.
    let code = unsafe { dmxp_status_json(name.as_ptr(), buf.as_mut_ptr().cast(), len) };
    assert_eq!(buf[len], b'#', "wrote past the end");
    let end = buf.iter().position(|&byte| byte == 0).unwrap_or(0);
    (code, String::from_utf8(buf[..end].to_vec()).unwrap())
}

fn reset(region: &TestRegion, force: bool) -> i32 {
    let name = CString::new(region.0.as_str()).unwrap();
    // SAFETY: a valid string.
    unsafe { dmxp_region_reset(name.as_ptr(), force) }
}

// ── Leaving no trace ─────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_missing_region_is_not_found_and_not_created() {
    let region = TestRegion::new("missing");
    let err = read(&region).unwrap_err();
    assert!(matches!(DmxpError::from_io(&err), Some(DmxpError::RegionNotFound(_))), "{err}");
    assert_eq!(json(&region, 100).0, NOT_FOUND);
    assert!(shared_memory_size(&region.names().shm_name()).is_err());
    assert!(!region.names().lock_dir().unwrap().exists());
}

#[test]
#[serial]
fn looking_changes_nothing() {
    let region = TestRegion::new("trace");
    let mut child = TestChild::with_region(&region, MB);
    child.ok("producer jobs 8");
    child.ok("send 1 10");
    child.ok("send 1 5000"); // in the large-message store
    child.kill(); // leaves things that opening the region would repair
    let memory = memory(&region);
    let before = bytes(&*memory);
    for _ in 0..3 {
        assert_eq!(counts(&region, 255).waiting, 2);
    }
    assert!(bytes(&*memory) == before, "the region has changed");
}

#[test]
#[serial]
fn works_when_every_process_entry_is_taken() {
    let region = TestRegion::new("crowd");
    let open = Region::open(&region.0, MB).unwrap();
    let memory = memory(&region);
    for index in 0..MAX_PROCESSES {
        let offset = PROCESS_TABLE_OFFSET + index * size_of::<ProcessEntry>();
        // SAFETY: inside the region, and all fields are atomic.
        let entry = unsafe { &*memory.as_ptr().add(offset).cast::<ProcessEntry>() };
        if entry.state.load(SeqCst) == process_state::FREE {
            entry.incarnation.store(1, SeqCst);
            entry.state.store(process_state::IN_USE, SeqCst);
        }
    }
    let status = read(&region).unwrap();
    assert_eq!(status.processes.len(), MAX_PROCESSES);
    // Without lease files nobody can tell whether the made-up ones are alive.
    let unknown = status.processes.iter().filter(|p| p.liveness == Liveness::Unknown).count();
    assert_eq!(unknown, MAX_PROCESSES - 1);
    drop(open);
}

// ── Telling the truth ────────────────────────────────────────────────────────

#[test]
#[serial]
fn says_who_uses_each_channel_and_what_waits_in_it() {
    let region = TestRegion::new("users");
    let mut sender = TestChild::with_region(&region, MB);
    let mut receiver = TestChild::with_region(&region, MB);
    sender.ok("producer jobs 8");
    sender.ok("batch 1 10 8");
    receiver.ok("consumer jobs");
    receiver.ok("receive");

    let status = read(&region).unwrap();
    assert_eq!((status.region.as_str(), status.layout_version), (&*region.0, LAYOUT_VERSION));
    assert_eq!(status.size, MB);
    assert!(status.used.unwrap() > DATA_OFFSET && status.used.unwrap() < MB);
    assert!(status.threads >= 2);
    let store = status.store.as_ref().unwrap();
    assert_eq!((store.chunks, store.max_chunks, store.used), (1, Some(32), 0));
    // We aren't one of them, although we are looking.
    let pids: Vec<u32> = status.processes.iter().map(|process| process.pid).collect();
    assert_eq!(pids, [sender.pid(), receiver.pid()]);
    assert_eq!(status.channels.len(), 1);
    assert_eq!(status.channels[0].name.as_deref(), Some("jobs"));
    assert_eq!(status.senders(255), [sender.pid()]);
    assert_eq!(status.receivers(255), [receiver.pid()]);
    let counts_now = counts(&region, 255);
    assert_eq!((counts_now.capacity, counts_now.waiting, counts_now.sent), (8, 7, 8));
    assert!(!counts_now.is_full());
    sender.ok("send 1 10");
    assert!(counts(&region, 255).is_full());

    // After growing, messages from before still wait in the old ring.
    sender.ok("grow jobs 16");
    sender.ok("send 1 10");
    let grown = counts(&region, 255);
    assert_eq!((grown.capacity, grown.waiting, grown.waiting_from_before_growth), (16, 9, 8));
    assert!(!grown.is_full());

    sender.exit();
    receiver.exit();
    let status = read(&region).unwrap();
    assert!(status.processes.is_empty());
    assert!(status.senders(255).is_empty() && status.receivers(255).is_empty());
}

#[test]
#[serial]
fn a_dead_process_is_reported_but_uses_nothing() {
    let region = TestRegion::new("dead");
    let mut child = TestChild::with_region(&region, MB);
    child.ok("producer jobs 8");
    let pid = child.pid();
    child.signal(libc::SIGSTOP);
    child.wait_until_stopped();
    assert_eq!(read(&region).unwrap().senders(255), [pid], "a paused one counts");
    child.kill();
    let status = read(&region).unwrap();
    assert_eq!(status.processes.len(), 1);
    assert_eq!((status.processes[0].pid, status.processes[0].liveness), (pid, Liveness::Dead));
    assert_eq!(status.processes[0].sends_to, [255]);
    assert!(status.senders(255).is_empty());
}

#[test]
#[serial]
fn a_busy_channel_is_never_taken_for_a_damaged_one() {
    let region = TestRegion::new("busy");
    let builder = || ChannelBuilder::new("jobs").region(&region.0).capacity(2).region_size(MB);
    let (producer, consumer) = (builder().producer().unwrap(), builder().consumer().unwrap());
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| while !done.load(SeqCst) {
            let _ = producer.try_send(b"x");
        });
        scope.spawn(|| while !done.load(SeqCst) {
            let _ = consumer.try_receive();
        });
        // Not `counts`: a panic would leave the threads running.
        let states: Vec<_> = (0..500).map(|_| channel(&region, 255).state).collect();
        done.store(true, SeqCst);
        for state in states {
            assert!(matches!(&state, ChannelState::Usable(counts) if counts.waiting <= 2), "{state:?}");
        }
    });
}

// ── Whatever is in shared memory ─────────────────────────────────────────────

#[test]
#[serial]
fn a_damaged_channel_hides_only_itself() {
    let region = TestRegion::new("damage");
    let mut child = TestChild::with_region(&region, MB);
    child.ok("producer bad 8");
    child.ok("producer good 8");
    child.ok("send 1 10");
    child.exit();
    let memory = memory(&region);
    let entry = &mut header(&*memory).channels[255];

    entry.head.store(5, SeqCst); // past the tail
    assert!(matches!(channel(&region, 255).state, ChannelState::Damaged));
    entry.head.store(0, SeqCst);
    entry.tail.store(9, SeqCst); // more than fits
    assert!(matches!(channel(&region, 255).state, ChannelState::Damaged));
    entry.tail.store(u64::MAX, SeqCst);
    assert!(matches!(channel(&region, 255).state, ChannelState::Damaged));
    entry.tail.store(0, SeqCst);
    for capacity in [0, 3, 1 << 40, u64::MAX] {
        entry.capacity = capacity;
        let status = read(&region).unwrap();
        assert!(status.used.is_none());
        let bad = status.channels.iter().find(|channel| channel.number == 255).unwrap();
        assert_eq!(bad.name.as_deref(), Some("bad"));
        assert!(matches!(bad.state, ChannelState::Damaged));
        assert_eq!(counts(&region, 254).waiting, 1);
    }
    let text = json(&region, 1 << 16).1;
    assert!(text.contains(r#""used_bytes":null,"#), "{text}");
    assert!(text.contains(r#""state":"damaged","capacity":null,"#), "{text}");

    // SAFETY: inside the region.
    let info = unsafe { &mut *memory.as_ptr().add(CHANNEL_INFO_OFFSET).cast::<ChannelInfo>().add(254) };
    for (length, byte) in [(u32::MAX, b'x'), (4, 0xFF), (4, b'\n')] {
        info.name_len = length;
        info.name = [byte; MAX_CHANNEL_NAME];
        assert_eq!(channel(&region, 254).name, None);
    }
}

#[test]
#[serial]
fn a_growth_that_a_crash_interrupted_is_not_damage() {
    let region = TestRegion::new("interrupted");
    for point in ["grow.sealed", "grow.moved", "grow.counted"] {
        let mut child = TestChild::with_failpoint(&region, MB, point);
        child.ok("producer jobs 8");
        child.send("grow jobs 16");
        assert!(child.killed_by().is_some());
        let report = channel(&region, 255);
        assert!(matches!(report.state, ChannelState::Interrupted), "{point}: {report:?}");
        drop(Region::open(&region.0, MB).unwrap());
        assert_eq!(counts(&region, 255).capacity, 16, "{point}");
        assert_eq!(reset(&region, false), 0);
    }
}

#[test]
#[serial]
fn a_store_that_cannot_be_read_hides_only_itself() {
    let region = TestRegion::new("store");
    drop(Region::open(&region.0, MB).unwrap());
    dmxp::Core::sfu::remove_store(&region.names().store_namespace()).unwrap();
    let why = read(&region).unwrap().store.unwrap_err();
    assert!(why.contains("missing"), "{why}");
    assert!(json(&region, 1 << 16).1.contains(r#""store":null,"store_error":"the large"#));
}

#[test]
#[serial]
fn says_who_holds_the_lock_if_it_cannot_look() {
    let region = TestRegion::new("frozen");
    drop(Region::open(&region.0, MB).unwrap());
    let child = {
        let mut child = TestChild::spawn_with(&[("DMXP_FAILPOINT", "stop:region.locked")]);
        child.answer();
        child.send(&format!("open {} {MB}", region.0));
        child.wait_until_stopped();
        child
    };
    let err = read(&region).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    assert!(err.to_string().contains(&format!("process {}", child.pid())), "{err}");
}

#[test]
#[serial]
fn deleted_lock_files_are_reported_and_not_replaced() {
    let region = TestRegion::new("nolock");
    drop(Region::open(&region.0, MB).unwrap());
    let dir = region.names().lock_dir().unwrap();
    std::fs::remove_file(dir.join("admin.lock")).unwrap();
    for _ in 0..2 {
        let err = read(&region).unwrap_err();
        assert!(err.to_string().contains("were deleted"), "{err}");
        assert!(!dir.join("admin.lock").exists());
    }
}

// ── The C interface ──────────────────────────────────────────────────────────

#[test]
#[serial]
fn json_has_every_documented_field() {
    let region = TestRegion::new("js\"on");
    let mut child = TestChild::with_region(&region, MB);
    child.ok(r#"producer a"\é 8"#);
    child.ok("send 1 10");
    let pid = child.pid();
    let (length, text) = json(&region, 1 << 16);
    assert_eq!(length as usize, text.len());
    let status = read(&region).unwrap();
    let expected = format!(
        concat!(
            r#"{{"region":"{}","layout_version":4,"size_bytes":1048576,"used_bytes":{},"#,
            r#""store":{{"chunks":1,"max_chunks":32,"chunk_bytes":33554432,"used_bytes":0}},"#,
            r#""store_error":null,"limits":{{"processes":{{"used":1,"max":128}},"#,
            r#""threads":{{"used":{},"max":1024}},"channels":{{"used":1,"max":256}}}},"#,
            r#""processes":[{{"pid":{pid},"state":"alive","started_at_ms":{},"sends_to":[255],"#,
            r#""receives_from":[]}}],"channels":[{{"number":255,"name":"a\"\\é","state":"ok","#,
            r#""capacity":8,"full":false,"waiting":1,"waiting_from_before_growth":0,"sent":1,"#,
            r#""lost":0,"corrupt":0,"senders":[{pid}],"receivers":[]}}]}}"#,
        ),
        region.0.replace('"', "\\\""),
        status.used.unwrap(),
        status.threads,
        status.processes[0].started_at_ms,
        pid = pid,
    );
    assert_eq!(text, expected);

    // Truncated, but always whole characters and a terminator.
    let at = text.find('é').unwrap();
    assert_eq!(json(&region, at + 2), (length, text[..at].to_owned()));
    assert_eq!(json(&region, 1), (length, String::new()));
    let name = CString::new(region.0.as_str()).unwrap();
    // SAFETY: a null buffer is allowed.
    assert_eq!(unsafe { dmxp_status_json(name.as_ptr(), std::ptr::null_mut(), 0) }, length);
}

#[test]
#[serial]
fn a_bad_region_name_is_an_invalid_argument() {
    for name in [c"", c"\xff"] {
        // SAFETY: valid strings.
        unsafe {
            assert_eq!(dmxp_status_json(name.as_ptr(), std::ptr::null_mut(), 0), INVALID_ARG);
            assert_eq!(dmxp_region_reset(name.as_ptr(), true), INVALID_ARG);
        }
    }
}

#[test]
#[serial]
fn another_layout_version_is_refused_and_can_be_reset() {
    let region = TestRegion::new("old");
    drop(Region::open(&region.0, MB).unwrap());
    header(&*memory(&region)).version = 3;
    assert_eq!(json(&region, 100).0, INCOMPATIBLE_VERSION);
    assert_eq!(reset(&region, false), 0);
    assert_eq!(json(&region, 100).0, NOT_FOUND);
}

#[test]
#[serial]
fn reset_refuses_while_a_program_uses_the_region() {
    let region = TestRegion::new("reset");
    let child = TestChild::with_region(&region, MB);
    assert_eq!(reset(&region, false), BUSY);
    assert_eq!(read(&region).unwrap().processes[0].pid, child.pid());
    assert_eq!(reset(&region, true), 0);
    assert_eq!(json(&region, 100).0, NOT_FOUND);
    assert_eq!(reset(&region, false), 0, "nothing to reset");
}

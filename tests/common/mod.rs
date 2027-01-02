//! Helpers for tests that need several processes.
//!
//! A child process is this same test binary, re-executed to run only the test named
//! `child_process`, which hands over to [`run_child`]. It reads commands from stdin and
//! answers each with one line. Regions are named after the parent's PID, so tests don't
//! disturb each other or the default region.
#![allow(dead_code)]

use dmxp::Core::alloc::SharedMemoryAllocator;
use dmxp::Core::region::{claims::ClaimKind, Region, RegionName};
use dmxp::Core::sfu::BlobStoreBuilder;
use dmxp::DmxpError;
use dmxp::MPMC::Buffer::layout::{RecoveryLog, RECOVERY_LOG_OFFSET};
use dmxp::MPMC::{ChannelBuilder, Consumer, Producer};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc::{channel, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CHILD_ENV: &str = "DMXP_TEST_CHILD";
/// Marks our answers among whatever the test harness prints.
const MARK: &str = "@@";
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);
pub const MB: usize = 1024 * 1024;

/// A region name that is reset, with its lock files removed, when the test ends.
pub struct TestRegion(pub String);

impl TestRegion {
    pub fn new(tag: &str) -> Self {
        Self(format!("t{}_{tag}", std::process::id()))
    }

    pub fn names(&self) -> RegionName {
        RegionName::new(&self.0).unwrap()
    }
}

impl Drop for TestRegion {
    fn drop(&mut self) {
        let _ = Region::reset(&self.0, true);
        let _ = std::fs::remove_dir_all(self.names().lock_dir().unwrap());
    }
}

/// For serial tests of APIs with no region argument. Override the environment
/// once per test binary, before opening handles or spawning workers. Only the
/// generated name is ever passed to reset, even if the environment changes.
#[must_use]
pub fn isolated_default_region() -> TestRegion {
    static NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let name = NAME.get_or_init(|| {
        let name = format!("test_{}_{:016x}", std::process::id(), fastrand::u64(..));
        std::env::set_var("DMXP_REGION", &name);
        name
    });
    TestRegion(name.clone())
}

pub struct TestChild {
    process: Child,
    stdin: ChildStdin,
    answers: Receiver<String>,
}

impl TestChild {
    pub fn spawn() -> Self {
        Self::spawn_with(&[])
    }

    pub fn spawn_with(env: &[(&str, &str)]) -> Self {
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args(["child_process", "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD_ENV, "1")
            .envs(env.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = BufReader::new(process.stdout.take().unwrap());
        let (tx, answers) = channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                if let Some(at) = line.find(MARK) {
                    if tx.send(line[at + MARK.len()..].to_string()).is_err() {
                        return;
                    }
                }
            }
        });
        Self {
            stdin: process.stdin.take().unwrap(),
            process,
            answers,
        }
    }

    /// Spawn a child, wait until it runs, and let it open `region`.
    pub fn with_region(region: &TestRegion, size: usize) -> Self {
        Self::with_failpoint(region, size, "")
    }

    /// Like `with_region`, with `DMXP_FAILPOINT` set.
    pub fn with_failpoint(region: &TestRegion, size: usize, failpoint: &str) -> Self {
        let mut child =
            Self::spawn_with(&[("DMXP_FAILPOINT", failpoint), ("DMXP_REGION", &region.0)]);
        child.answer();
        child.ok(&format!("open {} {size}", region.0));
        child
    }

    pub fn pid(&self) -> u32 {
        self.process.id()
    }

    pub fn send(&mut self, command: &str) {
        // Fails if the child is dead; the missing answer then says so.
        let _ = writeln!(self.stdin, "{command}");
    }

    pub fn answer(&mut self) -> String {
        self.answers
            .recv_timeout(ANSWER_TIMEOUT)
            .unwrap_or_else(|err| panic!("child {} didn't answer: {err}", self.pid()))
    }

    /// The next answer, if it comes within `timeout`.
    pub fn try_answer(&mut self, timeout: Duration) -> Option<String> {
        self.answers.recv_timeout(timeout).ok()
    }

    pub fn ask(&mut self, command: &str) -> String {
        self.send(command);
        self.answer()
    }

    pub fn ok(&mut self, command: &str) -> String {
        let answer = self.ask(command);
        assert!(!answer.starts_with("error"), "{command}: {answer}");
        answer
    }

    pub fn signal(&self, signal: i32) {
        // SAFETY: the child hasn't been waited for, so the PID is still its own.
        assert_eq!(unsafe { libc::kill(self.pid() as i32, signal) }, 0);
    }

    /// Wait for a `stop:` failpoint to pause the child.
    pub fn wait_until_stopped(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut status = 0;
        // SAFETY: a valid destination, and the child hasn't been waited for.
        while unsafe { libc::waitpid(self.pid() as i32, &mut status, libc::WUNTRACED | libc::WNOHANG) } == 0 {
            assert!(Instant::now() < deadline, "the child didn't stop");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(libc::WIFSTOPPED(status), "the child died instead of stopping");
    }

    /// `kill -9`, and wait until it is gone.
    pub fn kill(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }

    /// Wait for the child to die, and return the signal that killed it.
    pub fn killed_by(&mut self) -> Option<i32> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                return status.signal();
            }
            assert!(Instant::now() < deadline, "child {} didn't die", self.pid());
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Let it finish normally, running all destructors.
    pub fn exit(mut self) {
        self.send("exit");
        assert!(self.process.wait().unwrap().success());
    }
}

impl Drop for TestChild {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn describe(err: &std::io::Error) -> String {
    match DmxpError::from_io(err) {
        Some(err) => format!("error {err:?}"),
        None => format!("error {:?} {err}", err.kind()),
    }
}

fn namespace(region: &Region) -> String {
    RegionName::new(region.name()).unwrap().store_namespace()
}

/// Serve commands until stdin closes. Does nothing unless this process is a `TestChild`.
pub fn run_child() {
    if std::env::var_os(CHILD_ENV).is_none() {
        return;
    }
    let mut region: Option<Arc<Region>> = None;
    let mut producer: Option<Producer> = None;
    let mut consumer: Option<Consumer> = None;
    let mut old_store = None;
    println!("{MARK}ready");
    for line in std::io::stdin().lock().lines().map_while(Result::ok) {
        let words: Vec<&str> = line.split_whitespace().collect();
        let number = |i: usize| words[i].parse::<usize>().unwrap();
        // The channel is a name or a number, and the capacity can be missing.
        let builder = || {
            let builder = ChannelBuilder::new(words[1]).region(region.as_ref().unwrap().name());
            match words.get(2) {
                Some(capacity) => builder.capacity(capacity.parse().unwrap()),
                None => builder,
            }
        };
        let answer = match words[0] {
            // open <region> <size>: answers with the region ID and whether we created it
            "open" => Region::open(words[1], number(2)).map(|opened| {
                let answer = format!("{} {}", opened.id(), opened.was_created());
                region = Some(opened);
                answer
            }),
            // producer <channel> [capacity]
            "producer" => builder().producer().map(|p| {
                producer = Some(p);
                "ok".into()
            }),
            // consumer <channel> [capacity]
            "consumer" => builder().consumer().map(|c| {
                consumer = Some(c);
                "ok".into()
            }),
            // remove <channel>
            "remove" => region.as_ref().unwrap().remove_channel(words[1]).map(|()| "ok".into()),
            // send <byte> <length>
            "send" => producer
                .as_ref()
                .unwrap()
                .try_send(vec![number(1) as u8; number(2)])
                .map(|()| "ok".into()),
            // send_blocking <byte> <length>: wait for room, for ever
            "send_blocking" => producer
                .as_ref()
                .unwrap()
                .send_timeout(vec![number(1) as u8; number(2)], Duration::MAX)
                .map(|()| "ok".into()),
            // batch <byte> <length> <count>
            "batch" => {
                let message = vec![number(1) as u8; number(2)];
                let batch = vec![&message[..]; number(3)];
                producer.as_ref().unwrap().try_send_batch(&batch).map(|()| "ok".into())
            }
            "receive_blocking" => consumer
                .as_ref()
                .unwrap()
                .receive()
                .map(|data| format!("{} {}", data[0], data.len())),
            // hold <channel>: receive a message through the C interface into a buffer that is
            // too small, so that the handle keeps it
            "hold" => Ok(hold_message(number(1) as u32)),
            // flood <producer number> <file> [milliseconds]: send until killed, or for that
            // long. See `stress_message`.
            "flood" => {
                let end = words.get(3).map(|_| Instant::now() + Duration::from_millis(number(3) as u64));
                flood(producer.as_ref().unwrap(), number(1) as u64, words[2], end);
                Ok("ok".into())
            }
            // grow <channel> <capacity>: answers with the capacity that the channel has now
            "grow" => {
                let allocator = SharedMemoryAllocator::from_region(Arc::clone(region.as_ref().unwrap()));
                allocator.grow_channel(words[1], number(2)).map(|capacity| capacity.to_string())
            }
            // drain <file>: receive until killed
            "drain" => drain(consumer.as_ref().unwrap(), words[1]),
            "receive" => consumer.as_ref().unwrap().try_receive().map(|message| match message {
                Some(data) => format!("{} {}", data[0], data.len()),
                None => "empty".into(),
            }),
            // free-leftovers: answers with the number of chunks freed
            "free-leftovers" => {
                region.as_ref().unwrap().free_leftovers().map(|chunks| chunks.to_string())
            }
            // claim <channel> <position>: announce a claim and stay in it
            "claim" => region.as_ref().unwrap().begin_operation().map(|mut op| {
                op.announce(ClaimKind::Producing, number(1) as u32, number(2) as u64, 1);
                std::mem::forget(op);
                "ok".into()
            }),
            // keep-store: store something, and keep a handle to the store that frees chunks
            // as soon as they are read
            "keep-store" => {
                let store = BlobStoreBuilder::new()
                    .with_shared_attach(&namespace(region.as_ref().unwrap()), 0)
                    .with_decay_timeout(0)
                    .with_cleanup_interval(None)
                    .build()
                    .unwrap();
                let handle = store.append_shared(&[9; 100]).unwrap();
                old_store = Some((store, handle));
                Ok("ok".into())
            }
            // use-store: do with it whatever a process that missed a reset might still do.
            // Answers with the number of chunks freed.
            "use-store" => {
                let (store, handle) = old_store.as_ref().unwrap();
                store.acknowledge_shared(handle);
                let _ = store.append_shared(&[9; 100]);
                Ok(store.cleanup_shared().to_string())
            }
            "fork" => Ok(fork_and_report(
                region.as_ref().unwrap(),
                producer.as_ref().unwrap(),
                consumer.as_ref().unwrap(),
            )),
            // close-channel: keep the region open
            "close-channel" => {
                producer = None;
                consumer = None;
                Ok("ok".into())
            }
            "close" | "exit" => {
                producer = None;
                consumer = None;
                region = None;
                old_store = None;
                if words[0] == "exit" {
                    std::process::exit(0);
                }
                Ok("ok".into())
            }
            other => panic!("unknown command {other}"),
        };
        println!("{MARK}{}", answer.unwrap_or_else(|err| describe(&err)));
    }
}

/// Message `sequence` of a stress-test producer. Everything in it follows from its ID, so a
/// receiver can tell if anything is wrong with it. About 1 in 64 is large, unless
/// `DMXP_STRESS_SMALL` is set.
pub fn stress_message(id: u64) -> Vec<u8> {
    let mix = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    let large = mix % 64 == 0 && std::env::var_os("DMXP_STRESS_SMALL").is_none();
    let length = if large { 2000 + mix % 8000 } else { 8 + mix % 200 } as usize;
    let mut message = vec![id as u8 ^ 0x5A; length];
    message[..8].copy_from_slice(&id.to_le_bytes());
    message
}

fn log_file(path: &str) -> std::fs::File {
    std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap()
}

/// Writes the ID of each message to `path` once `send` has succeeded. Returns only if there
/// is an `end`.
fn flood(producer: &Producer, number: u64, path: &str, end: Option<Instant>) {
    let mut sent = log_file(path);
    let over = || end.is_some_and(|end| Instant::now() >= end);
    for id in (number << 32).. {
        let message = stress_message(id);
        // Some wait for room, and some look again at once.
        let limit = Duration::from_millis(id % 4);
        while let Err(err) = producer.send_timeout(&message, limit) {
            assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock, "{err}");
            if over() {
                return;
            }
            std::thread::yield_now();
        }
        sent.write_all(&id.to_le_bytes()).unwrap();
        if over() {
            return;
        }
    }
}

/// Writes the ID of each message to `path`, or `u64::MAX` if it is damaged. Never returns.
fn drain(consumer: &Consumer, path: &str) -> ! {
    let mut received = log_file(path);
    loop {
        let id = match consumer.receive_timeout(Duration::from_millis(50)) {
            Ok(Some(message)) => {
                let id = u64::from_le_bytes(message[..8].try_into().unwrap());
                if message == stress_message(id) { id } else { u64::MAX }
            }
            Ok(None) => continue,
            Err(err) => {
                eprintln!("receive: {err}");
                u64::MAX
            }
        };
        received.write_all(&id.to_le_bytes()).unwrap();
    }
}

fn hold_message(channel: u32) -> String {
    use dmxp::ffi::{dmxp_consumer_open, dmxp_consumer_receive_ext};
    let channel = std::ffi::CString::new(channel.to_string()).unwrap();
    let (mut buffer, mut length) = ([0u8; 1], 1);
    // SAFETY: the channel is a valid string, the handle is checked and never freed, and the
    // buffer has the length we pass.
    let code = unsafe {
        let handle = dmxp_consumer_open(channel.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());
        dmxp_consumer_receive_ext(handle, 0, buffer.as_mut_ptr(), &mut length, std::ptr::null_mut())
    };
    format!("{code} {length}")
}

/// Fork. The new process tries to use `region`, reports through a pipe, and then sleeps
/// until killed. Returns its PID and its report.
fn fork_and_report(region: &Arc<Region>, producer: &Producer, consumer: &Consumer) -> String {
    let mut pipe = [0; 2];
    // SAFETY: `pipe` has room for two descriptors.
    assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
    // SAFETY: the child only runs the code below and never returns to the harness.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        let check = |result: std::io::Result<()>| match result {
            Err(err) => describe(&err).replace("error ", ""),
            Ok(()) => "usable".to_string(),
        };
        let inherited = [
            check(region.check_usable()),
            check(region.begin_operation().map(drop)),
            check(region.lock_admin().map(drop)),
            check(producer.send(b"inherited")),
            check(producer.send_batch(&[b"inherited"])),
            check(producer.send_batch(&[])),
            check(consumer.try_receive_with_meta().map(drop)),
            check(consumer.peek().map(drop)),
        ];
        let own = match Region::attach(region.name()) {
            Ok(own) => format!("own:{}", own.owner() != region.owner() && own.check_usable().is_ok()),
            Err(err) => describe(&err),
        };
        let report = format!("{} {own}\n", inherited.join(" "));
        // SAFETY: the descriptors are open, and `report` is valid for its length.
        unsafe {
            libc::write(pipe[1], report.as_ptr().cast(), report.len());
            libc::close(pipe[1]);
            // Don't keep the test's pipes open, and don't outlive a broken test for long.
            libc::close(0);
            libc::close(1);
            libc::alarm(60);
            loop {
                libc::pause();
            }
        }
    }
    // SAFETY: both ends are ours; `File` takes over the read end.
    let read_end = unsafe {
        libc::close(pipe[1]);
        <std::fs::File as std::os::fd::FromRawFd>::from_raw_fd(pipe[0])
    };
    let mut report = String::new();
    BufReader::new(read_end).read_line(&mut report).unwrap();
    format!("{pid} {}", report.trim())
}

/// Far more than recovery needs, even on a busy machine.
pub const PATIENCE: Duration = Duration::from_secs(10);

/// Attempt again and again, until there is a result or `PATIENCE` is over.
pub fn until<T>(what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(value) = attempt() {
            return value;
        }
        assert!(start.elapsed() < PATIENCE, "waited too long for {what}");
        std::thread::sleep(Duration::from_micros(200));
    }
}

/// Keeps every maintenance thread from looking for dead processes, by pretending that another
/// one just did. What still works then is due to the stuck senders and receivers themselves.
pub struct NoSweeps(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl NoSweeps {
    pub fn new(region: &Arc<Region>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (stopped, region) = (Arc::clone(&stop), Arc::clone(region));
        let allocator = SharedMemoryAllocator::from_region(Arc::clone(&region));
        let base = allocator.header_ptr() as *const u8 as usize;
        let thread = std::thread::spawn(move || {
            // SAFETY: inside the mapping, which `region` keeps alive.
            let log = unsafe { &*((base + RECOVERY_LOG_OFFSET) as *const RecoveryLog) };
            while !stopped.load(SeqCst) {
                let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
                // SAFETY: a valid destination.
                unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
                log.last_sweep_ns.store(now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64, SeqCst);
                std::thread::sleep(Duration::from_millis(5));
            }
            drop((region, allocator));
        });
        // Let a sweep that already started finish.
        std::thread::sleep(Duration::from_millis(20));
        Self(stop, Some(thread))
    }
}

impl Drop for NoSweeps {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
        self.1.take().unwrap().join().unwrap();
    }
}

/// Every ID in a log of `flood` or `drain`, which is then removed. A last one that was cut off
/// by a kill doesn't count.
pub fn read_log(path: &std::path::Path) -> Vec<u64> {
    let bytes = std::fs::read(path).unwrap_or_default();
    let _ = std::fs::remove_file(path);
    bytes.chunks_exact(8).map(|id| u64::from_le_bytes(id.try_into().unwrap())).collect()
}

/// The ID of a `stress_message`, which must be intact.
pub fn checked_id(message: &[u8]) -> u64 {
    let id = u64::from_le_bytes(message[..8].try_into().unwrap());
    assert!(message == stress_message(id), "a damaged message");
    id
}

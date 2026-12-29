//! A background thread per open region, for work that must never slow down a send or receive.

use std::io;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::registry::lock;
use super::RegionCore;

/// Time between rounds.
pub const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(500);

/// Runs once per round. Closing the region waits for the current round to finish, so a task
/// shouldn't block for long: use `RegionCore::try_lock_admin`, not `lock_admin`.
pub type MaintenanceTask = Box<dyn FnMut(&RegionCore) + Send>;

#[derive(Default)]
struct Shared {
    stop: Mutex<bool>,
    wake: Condvar,
    tasks: Mutex<Vec<MaintenanceTask>>,
}

pub(super) struct Maintenance {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl Maintenance {
    pub(super) fn start(core: Weak<RegionCore>) -> io::Result<Self> {
        let shared = Arc::new(Shared::default());
        let for_thread = Arc::clone(&shared);
        let thread = thread::Builder::new()
            .name("dmxp-maintenance".into())
            .spawn(move || run(&for_thread, &core))?;
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    pub(super) fn add(&self, task: MaintenanceTask) {
        lock(&self.shared.tasks).push(task);
    }

    /// Stop the thread and wait for it, so it no longer uses the region.
    pub(super) fn stop(&mut self) {
        *lock(&self.shared.stop) = true;
        self.shared.wake.notify_all();
        if let Some(thread) = self.thread.take() {
            // A task that drops the last handle would otherwise wait for itself.
            if thread.thread().id() != thread::current().id() {
                let _ = thread.join();
            }
        }
    }

    /// After a fork the thread exists only in the parent, so there is nothing to wait for.
    pub(super) fn abandon(&mut self) {
        std::mem::forget(self.thread.take());
    }
}

fn run(shared: &Shared, core: &Weak<RegionCore>) {
    loop {
        let stop = lock(&shared.stop);
        let (stop, _) = shared
            .wake
            .wait_timeout_while(stop, MAINTENANCE_INTERVAL, |stop| !*stop)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *stop {
            return;
        }
        drop(stop);
        let Some(core) = core.upgrade() else { return };
        for task in lock(&shared.tasks).iter_mut() {
            task(&core);
        }
    }
}

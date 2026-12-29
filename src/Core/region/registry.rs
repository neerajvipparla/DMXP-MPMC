//! Regions this process has open, so that opening one twice shares a single mapping.

use std::collections::HashMap;
use std::ptr;
use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use super::Region;

/// One region name. Its lock is held while the region is being opened, so threads that open
/// the same region at once all get the same object.
pub(super) type Slot = Arc<Mutex<Weak<Region>>>;
type Slots = Mutex<HashMap<String, Slot>>;

/// Created on first use and never freed. A pointer rather than a plain static so that a
/// forked child can start over: a lock in the old one may be held by a thread that doesn't
/// exist in the child.
static SLOTS: AtomicPtr<Slots> = AtomicPtr::new(ptr::null_mut());

fn slots() -> &'static Slots {
    // Acquire pairs with the release below, so the map is initialised.
    let current = SLOTS.load(Ordering::Acquire);
    if !current.is_null() {
        // SAFETY: only ever set to a leaked box, so it is valid forever.
        return unsafe { &*current };
    }
    let new = Box::into_raw(Box::default());
    match SLOTS.compare_exchange(ptr::null_mut(), new, Ordering::AcqRel, Ordering::Acquire) {
        // SAFETY: just leaked.
        Ok(_) => unsafe { &*new },
        Err(winner) => {
            // SAFETY: `new` was never shared; `winner` is a leaked box as above.
            unsafe {
                drop(Box::from_raw(new));
                &*winner
            }
        }
    }
}

pub(super) fn slot(name: &str) -> Slot {
    Arc::clone(lock(slots()).entry(name.to_string()).or_default())
}

/// Lock a mutex whose data stays valid even if a holder panicked.
pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs in the fork handler: must not allocate, free or lock.
pub(super) fn forget_after_fork() {
    SLOTS.store(ptr::null_mut(), Ordering::Release);
}

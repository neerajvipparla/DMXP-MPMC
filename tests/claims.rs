//! Claim cells: who may use them, and that a reader never sees a mixture of two claims.

mod common;

use common::{TestRegion, MB};
use dmxp_mpmc::Core::region::claims::{CellState, Claim, ClaimKind};
use dmxp_mpmc::Core::region::Region;
use dmxp_mpmc::DmxpError;
use dmxp_mpmc::MPMC::Buffer::layout::MAX_CLAIM_CELLS;
use serial_test::serial;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn cells(region: &Region) -> Vec<CellState> {
    region.claim_cells().map(|(_, state)| state).collect()
}

#[test]
#[serial]
fn an_operation_shows_its_claim_and_then_goes_idle() {
    let name = TestRegion::new("cell");
    let region = Region::open(&name.0, MB).unwrap();
    assert!(cells(&region).is_empty());

    let mut op = region.begin_operation().unwrap();
    let index = op.cell_index();
    op.announce(ClaimKind::Storing, 7, 0, 0);
    let CellState::Claimed(storing) = region.claim_cell(index) else {
        panic!("not claimed");
    };
    assert_eq!(storing.kind, ClaimKind::Storing);
    assert!(!storing.covers(ClaimKind::Storing, 7, 0), "no slot is claimed yet");

    op.announce(ClaimKind::Producing, 7, 100, 3);
    let CellState::Claimed(producing) = region.claim_cell(index) else {
        panic!("not claimed");
    };
    let expected = Claim {
        owner: region.owner(),
        operation: storing.operation, // Still the same send.
        kind: ClaimKind::Producing,
        channel: 7,
        position: 100,
        count: 4, // Rounded up to a power of two.
    };
    assert_eq!(producing, expected);
    op.finish();
    let owner = region.owner();
    assert_eq!(
        region.claim_cell(index),
        CellState::Idle { owner, operation: storing.operation }
    );

    // The next operation reuses the cell under a new number.
    let mut op = region.begin_operation().unwrap();
    assert_eq!(op.cell_index(), index);
    op.announce(ClaimKind::Consuming, 1, 5, 1);
    let CellState::Claimed(consuming) = region.claim_cell(index) else {
        panic!("not claimed");
    };
    assert_eq!(consuming.operation, storing.operation + 1);
}

#[test]
#[serial]
fn covers_checks_kind_channel_and_range_without_overflow() {
    let name = TestRegion::new("covers");
    let region = Region::open(&name.0, MB).unwrap();
    let claim = |position, count| Claim {
        owner: region.owner(),
        operation: 1,
        kind: ClaimKind::Producing,
        channel: 2,
        position,
        count,
    };
    let c = claim(10, 3);
    for (position, covered) in [(9, false), (10, true), (12, true), (13, false)] {
        assert_eq!(c.covers(ClaimKind::Producing, 2, position), covered, "{position}");
    }
    assert!(!c.covers(ClaimKind::Consuming, 2, 10));
    assert!(!c.covers(ClaimKind::Producing, 3, 10));
    assert!(!claim(10, 0).covers(ClaimKind::Producing, 2, 10));
    assert!(claim(u64::MAX, u64::MAX).covers(ClaimKind::Producing, 2, u64::MAX));
}

/// Protecting a slot too many only delays its recovery; one too few loses a live message.
#[test]
#[serial]
fn an_announced_claim_covers_every_slot_and_few_others() {
    let name = TestRegion::new("rounded");
    let region = Region::open(&name.0, MB).unwrap();
    let mut op = region.begin_operation().unwrap();
    let index = op.cell_index();
    let wrap = 1u64 << 48;
    for position in [0, 1000, wrap - 3, wrap, 5 * wrap - 1, u64::MAX - 1] {
        for count in (1..=17).chain([1000, 1 << 20]) {
            op.announce(ClaimKind::Consuming, 255, position, count);
            let CellState::Claimed(claim) = region.claim_cell(index) else {
                panic!("not claimed");
            };
            let covers = |offset| claim.covers(ClaimKind::Consuming, 255, position.wrapping_add(offset));
            let context = format!("{count} from {position}: {claim:?}");
            assert!((0..count).step_by(count as usize / 16 + 1).all(covers) && covers(count - 1), "{context}");
            assert!(!covers(u64::MAX), "the slot before: {context}");
            assert!(!covers(2 * count - (count == 1) as u64), "{context}");
        }
    }
    op.announce(ClaimKind::Consuming, 255, 7, u64::MAX);
    let CellState::Claimed(claim) = region.claim_cell(index) else {
        panic!("not claimed");
    };
    assert!(claim.covers(ClaimKind::Consuming, 255, 7 + (1 << 40)));
}

#[test]
#[serial]
fn a_nested_operation_doesnt_disturb_the_outer_one() {
    let name = TestRegion::new("nested");
    let region = Region::open(&name.0, MB).unwrap();
    let mut outer = region.begin_operation().unwrap();
    outer.announce(ClaimKind::Consuming, 1, 5, 1);
    let mut inner = region.begin_operation().unwrap();
    inner.announce(ClaimKind::Producing, 2, 9, 1);
    assert_ne!(outer.cell_index(), inner.cell_index());
    drop(inner);
    let CellState::Claimed(claim) = region.claim_cell(outer.cell_index()) else {
        panic!("the outer claim is gone");
    };
    assert!(claim.covers(ClaimKind::Consuming, 1, 5));
}

#[test]
#[serial]
fn a_thread_returns_its_cell_when_it_exits() {
    let name = TestRegion::new("exit");
    let region = Region::open(&name.0, MB).unwrap();
    // More threads than cells, one after the other.
    for _ in 0..MAX_CLAIM_CELLS + 10 {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut op = region.begin_operation().unwrap();
                op.announce(ClaimKind::Producing, 0, 0, 1);
            });
        });
    }
    // `scope` can return just before the thread's destructors have run.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cells(&region).is_empty() {
        assert!(Instant::now() < deadline, "{:?}", cells(&region));
        std::thread::yield_now();
    }
}

#[test]
#[serial]
fn a_full_table_is_an_error() {
    let name = TestRegion::new("fullcells");
    let region = Region::open(&name.0, MB).unwrap();
    // Nested operations each need a cell, which saves starting 1,024 threads.
    let mut ops: Vec<_> = (0..MAX_CLAIM_CELLS)
        .map(|_| region.begin_operation().unwrap())
        .collect();
    let err = region.begin_operation().err().unwrap();
    assert!(matches!(DmxpError::from_io(&err), Some(DmxpError::TableFull(_))), "{err}");
    ops.pop();
    region.begin_operation().unwrap();
}

#[test]
#[serial]
fn a_thread_can_use_two_regions_and_reopen_one() {
    let (a, b) = (TestRegion::new("two_a"), TestRegion::new("two_b"));
    let region_a = Region::open(&a.0, MB).unwrap();
    let region_b = Region::open(&b.0, MB).unwrap();
    region_a.begin_operation().unwrap().announce(ClaimKind::Producing, 0, 0, 1);
    region_b.begin_operation().unwrap().announce(ClaimKind::Producing, 0, 0, 1);
    assert_eq!((cells(&region_a).len(), cells(&region_b).len()), (1, 1));

    drop(region_a);
    let region_a = Region::open(&a.0, MB).unwrap();
    assert!(cells(&region_a).is_empty(), "closing returned the cell");
    region_a.begin_operation().unwrap().announce(ClaimKind::Producing, 0, 0, 1);
    assert_eq!(cells(&region_a).len(), 1);
}

/// The cell used last is cached. Whatever pushes it out of the cache mustn't lose it.
#[test]
#[serial]
fn cells_are_reused_after_nesting_and_switching_regions() {
    let (a, b) = (TestRegion::new("reuse_a"), TestRegion::new("reuse_b"));
    let region_a = Region::open(&a.0, MB).unwrap();
    let region_b = Region::open(&b.0, MB).unwrap();
    for _ in 0..100 {
        let outer = region_a.begin_operation().unwrap();
        let inner = region_a.begin_operation().unwrap();
        let other = region_b.begin_operation().unwrap();
        assert_ne!(outer.cell_index(), inner.cell_index());
        drop(outer);
        drop(other);
        drop(inner);
        region_b.begin_operation().unwrap();
    }
    assert_eq!((cells(&region_a).len(), cells(&region_b).len()), (2, 1));
}

#[test]
#[serial]
fn a_panic_ends_the_operation() {
    let name = TestRegion::new("panic");
    let region = Region::open(&name.0, MB).unwrap();
    let index = region.begin_operation().unwrap().cell_index();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut op = region.begin_operation().unwrap();
        op.announce(ClaimKind::Producing, 0, 0, 1);
        panic!("expected by the test");
    }));
    assert!(result.is_err());
    assert!(matches!(region.claim_cell(index), CellState::Idle { .. }));
}

/// One thread writes claims whose fields all follow from one number, while others check that
/// every claim they read is consistent, and that operation numbers never go back.
#[test]
#[serial]
fn readers_never_see_a_torn_claim() {
    let name = TestRegion::new("torn");
    let region = Region::open(&name.0, MB).unwrap();
    let done = AtomicBool::new(false);
    let seen: usize = std::thread::scope(|scope| {
        let readers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    let (mut seen, mut latest) = (0, 0);
                    while !done.load(Ordering::Relaxed) {
                        for (_, state) in region.claim_cells() {
                            let operation = match state {
                                CellState::Claimed(claim) => {
                                    let n = claim.position;
                                    assert_eq!(claim.count, 1 << (n % 31), "{claim:?}");
                                    assert_eq!(claim.channel, n as u32 % 251, "{claim:?}");
                                    // Two announcements in each operation, of `n` and `n + 1`.
                                    let number = n.div_ceil(2);
                                    assert!(claim.operation >= number, "{claim:?}");
                                    seen += 1;
                                    claim.operation
                                }
                                CellState::Idle { operation, .. } => operation,
                                CellState::Changing { .. } | CellState::Free => continue,
                            };
                            assert!(operation >= latest, "{operation} after {latest}");
                            latest = operation;
                        }
                    }
                    seen
                })
            })
            .collect();
        let end = Instant::now() + Duration::from_secs(2);
        let mut n = 0u64;
        while Instant::now() < end {
            for _ in 0..1000 {
                let mut op = region.begin_operation().unwrap();
                for _ in 0..2 {
                    n += 1;
                    op.announce(ClaimKind::Producing, n as u32 % 251, n, 1 << (n % 31));
                }
            }
        }
        done.store(true, Ordering::Relaxed);
        readers.into_iter().map(|r| r.join().unwrap()).sum()
    });
    assert!(seen > 0, "the readers never caught a claim, so this tested nothing");
}

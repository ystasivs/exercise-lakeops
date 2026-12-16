//! Part 3 cases beyond `waiting.rs`: other ways a slot appears, and lost wakeups.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use admission::{AcquireError, ClusterConfig, ClusterPool, Permit, PoolConfig};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const LONG: Duration = Duration::from_secs(60);

fn config(clusters: &[(&str, u64)]) -> PoolConfig {
    let clusters = clusters
        .iter()
        .map(|(name, max)| ClusterConfig::new(*name, *max))
        .collect();
    PoolConfig::default().group("g", clusters)
}

type Waiter = JoinHandle<Result<Permit, AcquireError>>;

/// Start a waiter and return once it is in the queue.
async fn start_waiter(pool: &Arc<ClusterPool>, wait: Duration) -> Waiter {
    let before = pool.queued("g");
    let waiter = tokio::spawn({
        let pool = Arc::clone(pool);
        async move { pool.acquire_timeout("g", wait).await }
    });
    while pool.queued("g") == before {
        tokio::task::yield_now().await;
    }
    waiter
}

/// The waiter's result, which must come long before its own deadline.
async fn promptly(waiter: Waiter) -> Result<Permit, AcquireError> {
    let result = timeout(Duration::from_secs(2), waiter).await;
    result.expect("waiter was not woken").unwrap()
}

#[tokio::test]
async fn raising_the_cap_wakes_every_waiter_that_fits() {
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let _held = pool.try_acquire("g").unwrap();
    let first = start_waiter(&pool, LONG).await;
    let second = start_waiter(&pool, LONG).await;
    assert_eq!(pool.queued("g"), 2);

    pool.set_max_running("g", "a", 3);

    let _permits = [promptly(first).await.unwrap(), promptly(second).await.unwrap()];
    assert_eq!(pool.running("g", "a"), Some(3));
    assert_eq!(pool.queued("g"), 0);
}

#[tokio::test]
async fn reload_that_adds_a_cluster_wakes_a_waiter() {
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let _held = pool.try_acquire("g").unwrap();
    let waiter = start_waiter(&pool, LONG).await;

    pool.reload(config(&[("a", 1), ("b", 1)]));

    assert_eq!(promptly(waiter).await.unwrap().cluster(), "b");
}

#[tokio::test]
async fn waiter_survives_a_reload_and_gets_the_released_slot() {
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let held = pool.try_acquire("g").unwrap();
    let waiter = start_waiter(&pool, LONG).await;

    pool.reload(config(&[("a", 1)]));
    tokio::task::yield_now().await;
    assert_eq!(pool.queued("g"), 1);
    held.release();

    assert_eq!(promptly(waiter).await.unwrap().cluster(), "a");
}

#[tokio::test]
async fn removing_the_group_ends_the_wait() {
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let _held = pool.try_acquire("g").unwrap();
    let waiter = start_waiter(&pool, LONG).await;

    pool.reload(PoolConfig::default());

    assert_eq!(promptly(waiter).await.err(), Some(AcquireError::UnknownGroup));
}

/// The first waiter is woken but cancelled before it runs. The wakeup must pass to the
/// second one. The test runtime is single-threaded, so the order is fixed.
#[tokio::test]
async fn cancelled_waiter_passes_its_wakeup_on() {
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let held = pool.try_acquire("g").unwrap();
    let first = start_waiter(&pool, LONG).await;
    let second = start_waiter(&pool, LONG).await;

    held.release();
    first.abort();

    assert!(promptly(second).await.is_ok());
}

#[tokio::test]
async fn extreme_waits_are_fine() {
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let held = pool.try_acquire("g").unwrap();
    assert_eq!(
        pool.acquire_timeout("g", Duration::ZERO).await.err(),
        Some(AcquireError::Timeout)
    );

    let waiter = start_waiter(&pool, Duration::MAX).await;
    held.release();
    assert!(promptly(waiter).await.is_ok());
}

/// In every round one release races with one caller joining the queue. Nothing else
/// releases a slot, so no later wakeup can hide a lost one: the caller would time out.
#[test]
fn release_racing_with_a_new_waiter_is_never_lost() {
    const ROUNDS: usize = 50_000;
    let pool = ClusterPool::new(config(&[("a", 1)]));
    let start = AtomicUsize::new(0);
    let finished = AtomicUsize::new(0);
    let spin_until = |counter: &AtomicUsize, value| {
        while counter.load(SeqCst) < value {
            std::hint::spin_loop();
        }
    };

    std::thread::scope(|s| {
        s.spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            for round in 1..=ROUNDS {
                spin_until(&start, round);
                let result = runtime.block_on(pool.acquire_timeout("g", Duration::from_secs(1)));
                let lost = result.is_err();
                drop(result);
                // Always report back, or the other thread would spin forever.
                finished.store(if lost { usize::MAX } else { round }, SeqCst);
                assert!(!lost, "round {round}: the release did not wake the waiter");
            }
        });
        for round in 1..=ROUNDS {
            let Ok(held) = pool.try_acquire("g") else {
                panic!("round {round}: the slot was not given back");
            };
            start.store(round, SeqCst);
            // Vary the delay to sweep the release across the waiter's steps.
            for _ in 0..round % 256 {
                std::hint::spin_loop();
            }
            held.release();
            spin_until(&finished, round);
            if finished.load(SeqCst) == usize::MAX {
                break;
            }
        }
    });
    assert_eq!(pool.queued("g"), 0);
}

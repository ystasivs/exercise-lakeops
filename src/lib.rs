//! Cluster admission control for a SQL gateway.
//!
//! A gateway fronts several *groups* of engine clusters (Trino, StarRocks, ...).
//! Every incoming query must be admitted to one cluster of its target group
//! before it is forwarded, and each cluster accepts at most `max_running`
//! concurrent queries. The gateway handles thousands of queries per second,
//! so `try_acquire` sits on the hot path of every request.
//!
//! See README.md for the tasks.

use std::cell::Cell;
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::pin::pin;
use std::sync::atomic::{fence, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::timeout;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfig {
    pub name: String,
    pub max_running: u64,
}

impl ClusterConfig {
    pub fn new(name: impl Into<String>, max_running: u64) -> Self {
        Self {
            name: name.into(),
            max_running,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolConfig {
    pub groups: HashMap<String, Vec<ClusterConfig>>,
}

impl PoolConfig {
    pub fn group(mut self, name: impl Into<String>, clusters: Vec<ClusterConfig>) -> Self {
        self.groups.insert(name.into(), clusters);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireError {
    /// The group does not exist in the current config.
    UnknownGroup,
    /// Every cluster in the group is at capacity.
    Busy,
    /// `acquire_timeout` waited for its full duration without getting a slot.
    Timeout,
}

/// Callers of one group waiting in `acquire_timeout`. Shared by all its clusters, since
/// a slot on any of them will do.
#[derive(Debug, Default)]
struct WaitQueue {
    queued: AtomicU64,
    notify: Notify,
}

impl WaitQueue {
    /// Count the caller as waiting until the returned guard is dropped, which also
    /// happens when its future is cancelled.
    fn enter(&self) -> Queued<'_> {
        self.queued.fetch_add(1, Ordering::Relaxed);
        Queued(self)
    }

    /// One slot was freed: wake one waiter, if there is any.
    fn slot_freed(&self) {
        // The releaser writes `running`, then reads `queued`; a waiter writes `queued`,
        // then reads `running`. With this fence and the one in `acquire_timeout`, at
        // least one of them sees the other's write. Without them both could read old
        // values: nobody is woken and the waiter sleeps next to a free slot.
        fence(Ordering::SeqCst);
        if self.queued.load(Ordering::Relaxed) > 0 {
            self.notify.notify_one();
        }
    }

    /// Capacity changed by an unknown amount: let every waiter look again.
    fn capacity_changed(&self) {
        self.notify.notify_waiters();
    }
}

struct Queued<'a>(&'a WaitQueue);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.queued.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct ClusterState {
    name: String,
    max_running: AtomicU64,
    running: AtomicU64,
    /// Total queries ever admitted; only goes up.
    admissions: AtomicU64,
    /// The wait queue of the cluster's group.
    queue: Arc<WaitQueue>,
}

impl ClusterState {
    fn new(config: &ClusterConfig, queue: Arc<WaitQueue>) -> Self {
        Self {
            name: config.name.clone(),
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
            admissions: AtomicU64::new(0),
            queue,
        }
    }

    fn running(&self) -> u64 {
        self.running.load(Ordering::Relaxed)
    }

    fn max_running(&self) -> u64 {
        self.max_running.load(Ordering::Relaxed)
    }

    /// Free slots. Zero when `running` is above the cap, which is a normal state after
    /// `set_max_running` lowers the cap of a busy cluster.
    fn available(&self) -> u64 {
        self.max_running().saturating_sub(self.running())
    }

    /// Take one slot, or return `false` if the cluster is full.
    ///
    /// The check and the increment must be one atomic step: with a separate load and
    /// store, two threads can both take the last slot and only one gets counted.
    /// `Relaxed` is enough because `running` guards no other memory.
    fn try_increment(&self) -> bool {
        self.running
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (current < self.max_running()).then_some(current + 1)
            })
            .is_ok()
    }

    fn decrement(&self) {
        self.running.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Take a slot on the freer of two random clusters. `None` means that this pair did not
/// work out, not that the group is full.
///
/// If every caller went for the least-loaded cluster, all threads would fight over one
/// `running` counter. Random pairs spread them out and still avoid loaded clusters.
fn take_from_random_pair(clusters: &[Arc<ClusterState>]) -> Option<&Arc<ClusterState>> {
    if clusters.len() < 2 {
        return None;
    }
    let (a, b) = random_pair(clusters.len());
    let (a, b) = (&clusters[a], &clusters[b]);
    let freer = if a.available() >= b.available() { a } else { b };
    freer.try_increment().then_some(freer)
}

/// Take a slot on the cluster with the most free slots. Losing the race for it says
/// nothing about the others, so look again; `None` means a scan found no free slot.
fn take_least_loaded(clusters: &[Arc<ClusterState>]) -> Option<&Arc<ClusterState>> {
    loop {
        let (state, free) = clusters
            .iter()
            .map(|c| (c, c.available()))
            .max_by_key(|&(_, free)| free)?;
        if free == 0 {
            return None;
        }
        if state.try_increment() {
            return Some(state);
        }
    }
}

/// Two different random indexes below `len`, which must be at least 2.
fn random_pair(len: usize) -> (usize, usize) {
    thread_local! {
        // xorshift64 state: never zero, and seeded differently in every thread.
        static RNG: Cell<u64> = Cell::new(RandomState::new().build_hasher().finish() | 1);
    }
    let random = RNG.with(|rng| {
        let mut x = rng.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        rng.set(x);
        x
    });
    // Scale each 32-bit half to its range; this avoids a division.
    let scale = |half: u64, range: usize| ((half * range as u64) >> 32) as usize;
    let a = scale(random & 0xffff_ffff, len);
    let b = scale(random >> 32, len - 1);
    // Skip over `a` so that the two always differ.
    (a, if b >= a { b + 1 } else { b })
}

struct Group {
    clusters: Vec<Arc<ClusterState>>,
    queue: Arc<WaitQueue>,
}

type Groups = HashMap<String, Group>;

/// State that outlives the config it came from.
#[derive(Default)]
struct Known {
    /// Keyed by (group, cluster name).
    clusters: HashMap<(String, String), Arc<ClusterState>>,
    /// Keyed by group.
    queues: HashMap<String, Arc<WaitQueue>>,
}

pub struct ClusterPool {
    /// Clusters in the current config: the ones that take queries.
    groups: RwLock<Groups>,
    /// Every cluster and group seen since startup, including removed ones, so that
    /// counters and waiters survive a reload. Never touched by `try_acquire`. Lock it before `groups`.
    known: Mutex<Known>,
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        let mut known = Known::default();
        Arc::new(Self {
            groups: RwLock::new(build_groups(&config, &mut known)),
            known: Mutex::new(known),
        })
    }

    fn find(&self, group: &str, cluster: &str) -> Option<Arc<ClusterState>> {
        let groups = self.groups.read().unwrap();
        groups.get(group)?.clusters.iter().find(|c| c.name == cluster).cloned()
    }

    /// Admit one query to a lightly loaded cluster of `group`, or fail fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        // Choose under the shared lock instead of copying the list: a copy bumps the
        // reference count of every cluster, and all threads share those counts.
        let groups = self.groups.read().unwrap();
        let clusters = &groups.get(group).ok_or(AcquireError::UnknownGroup)?.clusters;

        let state = take_from_random_pair(clusters)
            .or_else(|| take_least_loaded(clusters))
            .ok_or(AcquireError::Busy)?;
        state.admissions.fetch_add(1, Ordering::Relaxed);

        Ok(Permit {
            cluster: Arc::clone(state),
        })
    }

    /// Like `try_acquire`, but wait up to `wait` for a slot to free up.
    ///
    /// Waiters are woken in order, but a concurrent `try_acquire` may take the freed slot
    /// first; the waiter then goes back to waiting.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        group: &str,
        wait: Duration,
    ) -> Result<Permit, AcquireError> {
        match self.try_acquire(group) {
            Err(AcquireError::Busy) => {}
            result => return result,
        }
        let queue = match self.groups.read().unwrap().get(group) {
            Some(group) => Arc::clone(&group.queue),
            None => return Err(AcquireError::UnknownGroup),
        };

        let _queued = queue.enter();
        let wait_for_slot = async {
            loop {
                // Register first, then look: a slot freed after the look wakes us, and one
                // freed before it is found by the look.
                let mut notified = pin!(queue.notify.notified());
                notified.as_mut().enable();
                fence(Ordering::SeqCst); // Pairs with `WaitQueue::slot_freed`.
                match self.try_acquire(group) {
                    Err(AcquireError::Busy) => notified.await,
                    result => return result,
                }
            }
        };
        timeout(wait, wait_for_slot)
            .await
            .unwrap_or(Err(AcquireError::Timeout))
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, group: &str, cluster: &str) -> Option<u64> {
        self.find(group, cluster).map(|c| c.running())
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, group: &str) -> u64 {
        let groups = self.groups.read().unwrap();
        groups
            .get(group)
            .map_or(0, |g| g.queue.queued.load(Ordering::Relaxed))
    }

    /// Total queries ever admitted to a cluster (a metric scraped by Prometheus).
    pub fn admissions(&self, group: &str, cluster: &str) -> u64 {
        self.known
            .lock()
            .unwrap()
            .clusters
            .get(&(group.to_string(), cluster.to_string()))
            .map_or(0, |c| c.admissions.load(Ordering::Relaxed))
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        if let Some(state) = self.find(group, cluster) {
            state.max_running.store(max_running, Ordering::Relaxed);
            state.queue.capacity_changed();
        }
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    pub fn reload(&self, config: PoolConfig) {
        // Holding `known` until the swap is done keeps concurrent reloads in order.
        let mut known = self.known.lock().unwrap();
        let groups = build_groups(&config, &mut known);
        *self.groups.write().unwrap() = groups;
        // Waiters of a removed group must wake up too: they get `UnknownGroup`.
        known.queues.values().for_each(|q| q.capacity_changed());
    }

    /// Bonus: correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    pub async fn reconcile<F, Fut>(&self, group: &str, cluster: &str, fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        let target = fetch().await;
        if let Some(state) = self.find(group, cluster) {
            state.running.store(target, Ordering::Relaxed);
            state.queue.capacity_changed();
        }
    }
}

/// Build the groups of `config`, reusing the state of every cluster already in `known`
/// so that its counters carry over. Only the cap comes from the new config.
fn build_groups(config: &PoolConfig, known: &mut Known) -> Groups {
    let mut groups = Groups::new();
    for (group, clusters) in &config.groups {
        let queue = Arc::clone(known.queues.entry(group.clone()).or_default());
        let clusters = clusters
            .iter()
            .map(|c| {
                let state = known
                    .clusters
                    .entry((group.clone(), c.name.clone()))
                    .or_insert_with(|| Arc::new(ClusterState::new(c, Arc::clone(&queue))));
                state.max_running.store(c.max_running, Ordering::Relaxed);
                Arc::clone(state)
            })
            .collect();
        groups.insert(group.clone(), Group { clusters, queue });
    }
    groups
}

/// Proof of admission. The holder may run one query on `cluster()`.
///
/// Dropping the permit gives the slot back, so a cancelled or panicking query cannot
/// leak it. It holds the cluster it was counted on, not its name, so the decrement
/// always hits the counter that was incremented.
pub struct Permit {
    cluster: Arc<ClusterState>,
}

impl Permit {
    pub fn cluster(&self) -> &str {
        &self.cluster.name
    }

    /// Give the slot back once the query has finished.
    pub fn release(self) {
        // `self` is dropped here, and `Drop` does the work.
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.cluster.decrement();
        self.cluster.queue.slot_freed();
    }
}

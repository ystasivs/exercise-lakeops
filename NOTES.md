# Notes

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` did a separate `load` and `store`. Two threads could read the same `running` and both store `running + 1`, so two queries were admitted but one was counted, and the cap was exceeded. Each uncounted query still decremented on release, so `running` wrapped below zero to about `u64::MAX` and the cluster looked full until a restart. In release builds `max_running - running` then wrapped to more than `max_running`, so the broken cluster looked the least loaded, was picked every time, and made the whole group `Busy`. | `inc1_concurrent_acquires_never_exceed_the_cap`, `inc1_cluster_is_usable_after_a_spike` | Check and increment in one atomic step with `fetch_update` (a CAS loop). A stronger ordering would not help: `SeqCst` orders the load and the store but does not stop another thread running between them. |
| INC-2 | `available()` computed `max_running - running` and assumed `running` never exceeds the cap. Lowering the cap from 40 to 10 on a busy cluster breaks that legally. Debug builds panicked on the underflow. Release builds wrapped to a huge number, so the overloaded cluster looked the least loaded, was picked every time, and `try_increment` refused it: the whole group was `Busy` until that cluster drained to its new cap. | `inc2_lowering_the_cap_of_a_busy_cluster_keeps_the_group_available` (panics in debug, `Busy` in release) | `saturating_sub`: a cluster above its cap has zero free slots. Running queries finish normally, and it takes new ones once it is below the new cap. |
| INC-3 | Two causes. (1) `try_acquire` picked one cluster and returned `Busy` if it lost the race for that cluster's last slot, without looking at the rest of the group. Least-loaded selection makes this likely, because racing callers all pick the same cluster. (2) The non-atomic `store` from INC-1 could overwrite a concurrent release, which leaked a slot for good. | `inc3_losing_a_race_for_one_cluster_is_not_busy` (covers cause 1) | (1) After a lost race, scan the group again; return `Busy` only when a scan finds no free slot. A retry means another caller took the slot (or the cap was lowered), so the group as a whole makes progress. (2) Fixed with INC-1. Known limit: a scan reads clusters one by one, not as a snapshot, so when the group is almost full a slot that moves between clusters mid-scan can still give `Busy`. Closing that gap needs a lock on the hot path, which is not worth it. |
| INC-4 | Only an explicit `release()` gave a slot back; `Permit` had no `Drop`. When a client disconnects, its request future is dropped at an `.await` and the line that calls `release()` never runs, so the slot leaked until a restart. A panic or an early return with `?` leaked it the same way. | `inc4_cancelled_query_gives_its_slot_back`, `inc4_every_permit_gives_back_exactly_one_slot` | `Drop` for `Permit` does the decrement. `release(self)` only consumes the permit, so a slot is never given back twice. The permit now holds the `Arc<ClusterState>` it was counted on instead of the pool and two names: release needs no lock or lookup, and a permit that outlives a `reload` cannot decrement the new cluster's counter. |

## Part 2: Performance

Machine (CPU and core count): Apple M3 Pro, 11 cores (5 performance + 6 efficiency)

| Bench | Before (starter) | After Part 1 (corrected baseline) | After |
|-------|------------------|-----------------------------------|-------|
| acquire_release/1  | 491.37 ns, 2.04 Melem/s | 145.71 ns, 6.86 Melem/s | |
| acquire_release/4  | 938.78 ns, 4.26 Melem/s (invalid, see below) | 1.74 µs, 2.30 Melem/s | |
| acquire_release/16 | 5.58 µs, 2.87 Melem/s (invalid, see below) | 13.08 µs, 1.22 Melem/s | |

**The starter's 4 and 16 thread numbers do not measure admission.** The bench ignores
errors (`if let Ok(permit) = ...`), and with more than one thread the INC-1 race soon
wraps `running` below zero. From then on nearly every call returns `Busy`, which is
cheap: no `admissions` mutex, no permit, no release. I counted the successful calls in
the same workload (4M calls, 3 runs each):

| Threads | Starter: calls admitted | After Part 1: calls admitted |
|---------|-------------------------|------------------------------|
| 1  | 100% | 100% |
| 4  | 0.01% or less | 100% |
| 16 | 0.01% or less | 100% |

So the drop at 4 and 16 threads after Part 1 is not a regression: the code now does the
work that the starter was refusing. Only the 1 thread row compares like with like. It
got about 3.4x faster because the INC-3 and INC-4 fixes removed string allocations and
the lookup by name on release.

I use "After Part 1" to judge each change below, and still aim for 3x the starter's
published number on `acquire_release/16` (at least 8.6 Melem/s), which is the stricter
target.

Changes, and why each one helps (or didn't):

| Step | 1 thread | 4 threads | 16 threads |
|------|----------|-----------|------------|
| After Part 1 | 6.86 Melem/s | 2.30 Melem/s | 1.22 Melem/s |
| 1. `admissions` as an atomic | 18.40 Melem/s | 4.67 Melem/s | 3.20 Melem/s |
| 2. Choose under the read lock | 52.74 Melem/s | 4.50 Melem/s | 2.52 Melem/s |
| 3. Freer of two random clusters | 58.41 Melem/s | 5.94 Melem/s | 2.41 Melem/s |
| Part 3 added (waiting) | 56.92 Melem/s | 4.89 Melem/s | 2.50 Melem/s |

1. **`admissions` moved from a `Mutex<HashMap>` to an `AtomicU64` in `ClusterState`.**
   Every admission in every group took the same lock, built a `"group/cluster"` string and
   hashed it, all to add 1. Now it is one `fetch_add` on a cluster we already hold. With
   one thread the gain is the string, the hash lookup and the lock itself; with 16 it is
   also no longer queueing on one lock.
2. **Choose under the read lock instead of cloning the cluster list.** Each call copied
   the `Vec` and bumped the reference count of all 8 clusters, then undid it. Now only the
   chosen cluster's `Arc` is cloned, for the permit. One thread got 2.9x faster. **It did
   not help under contention: 16 threads got about 21% slower than step 1.** The shared
   writes that limit it are still there: the `RwLock` reader count, and `running` of the
   one least-loaded cluster that every thread picks. My guess, not measured, is that the
   copying spaced those writes out. Kept because the code is simpler, the uncontended
   cost is much lower, and it closes a gap in INC-6.
3. **Pick the freer of two random clusters, then fall back to the full scan.** Threads no
   longer all update the `running` counter of one cluster. 4 threads got 32% faster; **16
   threads did not change** (within noise), because something else limits them.

**What limits 16 threads is the `RwLock`.** Even a shared lock updates one reader count
twice per call, from every thread. I checked with a throwaway copy where `try_acquire`
reads an immutable snapshot with no lock (so `reload` does not work there): 65.2 Melem/s
at 4 threads and 28.5 Melem/s at 16. **The 8.6 Melem/s target is not met yet.** Next step:
split the lock into several, so that each thread reads through its own and `reload`
updates all of them.

Part 3 adds a fence and a read of `queued` to every release. That costs about 3% with one
thread and 18% with 4, and nothing measurable with 16.

Selection policy, and why: take two different random clusters and use the one with more
free slots. If that fails, scan the group and take the least loaded, so `Busy` still means
that a full scan found nothing. It reads 2 clusters instead of all and spreads threads
out, yet load stays even: the most loaded cluster loses to any other it is paired with.
With two clusters it is exactly least-loaded. Weak spot: pairs ignore cluster size, so in
a group with very different caps a big cluster gets less than its share until the small
ones fill up. Tests: `tests/selection.rs`.

## Part 3: Waiting for a slot

Each group has one `WaitQueue`: a `queued` counter and a `tokio::sync::Notify`. It is kept
across reloads, like the cluster state.

- **No lost wakeups.** A waiter registers with `Notify` first and checks for a slot second.
  The other way round, a slot freed between the two steps would wake nobody.
- **Memory ordering.** A release writes `running` and then reads `queued`; a waiter writes
  `queued` and then reads `running`. With `Relaxed` alone both could read old values, so
  both sides have a `SeqCst` fence between the write and the read.
- **Who wakes whom.** A dropped permit wakes one waiter. `set_max_running`, `reload` and
  `reconcile` wake all, because several slots may have appeared. If the group was removed,
  its waiters get `UnknownGroup`.
- **Cancellation.** `queued` is decremented by a guard's `Drop`. If a waiter is cancelled
  after being woken, `Notify` passes the wakeup to the next one.
- **Not strictly fair.** A new `try_acquire` can take a freed slot before the woken waiter
  does; the waiter then waits again and can time out under constant pressure. Strict order
  would need a shared queue check on the hot path.

Tests: `tests/waiting_extra.rs`. I also broke the code on purpose to check them. Checking
before registering is caught in 10/10 debug runs and 5/10 release runs. **Removing the
fences is not caught by any test**, so they rest on the argument above; the `RwLock` may
be hiding the problem today. A `loom` model would be the right check.

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

**INC-6.** `reload` built every `ClusterState` from zero. Running queries were forgotten,
so dashboards showed 0 and the cluster was filled again on top of them, above its cap.

Fix: `known` keeps the state of every cluster seen since startup, keyed by (group, name),
and `reload` reuses it and only updates the cap. This also covers a cluster that is
removed and added back while its old queries still run. `try_acquire` never touches
`known`. Tests: `inc6_reload_keeps_the_running_count_and_the_cap`,
`inc6_removed_cluster_is_remembered`, `inc6_reload_under_load_never_exceeds_the_cap` (8
threads against a constant reload; if `reload` drops the state it fails every time).

Guarantees: `running` and `admissions` are never reset by a reload, and old and new
queries count against the same cap. If the new cap is below `running`, the cluster takes
nothing until it drains (as in INC-2). `try_acquire` chooses while holding the shared
lock, so once `reload` returns no query is admitted to a removed cluster.

Cost: removed clusters stay in `known` until restart, one small entry per distinct name.
That would only matter if cluster names were generated without bound.

## Before shipping, I would still want

-

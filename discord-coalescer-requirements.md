# Discord-style In-Flight Request Coalescer — Implementation Requirements

**Purpose of this doc**

This is the spec for an in-flight request coalescer in Rust, inspired by Discord's
`data services` layer (see topic file
`topics/2026-06-07-discord-message-store-cassandra-scylladb-rust.md`). You are
implementing this yourself; this doc tells you WHAT must be true of the
finished code and HOW to verify it. It does not contain the implementation.

When you hit a design question that this doc doesn't answer, ping me. Don't
guess — coalescers are deceptively easy to get subtly wrong (the bugs are
race conditions that pass tests 999 times and leak on the thousandth).

---

## 1. Goal and one-line summary

> Given many concurrent callers asking for the same key at the same time, run
> the underlying work **exactly once**, fan the result out to every caller as
> a cheaply-shared `Arc<V>`, and never let caller cancellation corrupt or leak
> internal state.

This is the foundational primitive used to mitigate "hot key" load on a
backing store: if 100k clients all request `channel_id=42` simultaneously,
the backing DB sees exactly one read, not 100k.

---

## 2. Crate / file layout

You should produce a real Cargo project:

```
discord-coalescer/
├── Cargo.toml
├── src/
│   └── lib.rs          # public API + Coalescer implementation
└── tests/
    └── coalescer.rs    # integration tests (see §10)
```

**Dependencies (this is the minimal set; you may add others if you have a reason):**

```toml
[package]
name = "discord-coalescer"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time"] }

[dev-dependencies]
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time", "test-util"] }
```

Notes:
- Stay on the standard library + `tokio`. Do not pull in `dashmap`, `futures`,
  `async-trait`, or `tracing`. The point is to understand the primitives.
- No `unsafe` anywhere. If you find yourself wanting it, reach out first.

---

## 3. Public API (the surface you must expose)

### 3.1 The struct

```rust
pub struct Coalescer<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    // implementation detail — your choice of internal fields
}
```

Bounds on `K` and `V` are non-negotiable. `K` must be `Clone` because the
internal map needs to own a copy; `V` does **not** need `Clone` because we
fan out via `Arc<V>`.

### 3.2 Constructor

```rust
pub fn new(max_inflight: usize, neg_cache_ttl: Duration) -> Self;
```

| Param | Meaning |
|---|---|
| `max_inflight` | Maximum number of **concurrent worker tasks** across all keys for this Coalescer instance. Backed by a `tokio::sync::Semaphore`. |
| `neg_cache_ttl` | Duration that a failed-key result is "remembered" as a negative cache entry; subsequent calls within this window return `NegativeCached` without running work. |

A `max_inflight` of 0 should be considered a programming error (semaphore of 0
deadlocks immediately). You may `assert!(max_inflight > 0)` or document it as
UB. Pick one and be consistent.

### 3.3 The `get` method — the heart of the API

```rust
pub async fn get<F>(&self, key: K, work: F) -> Result<Arc<V>, CoalesceError>
where
    F: FnOnce() -> BoxFut<Result<V, DynError>> + Send + 'static;
```

Type aliases (export these publicly):

```rust
pub type BoxFut<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
pub type DynError  = Arc<dyn std::error::Error + Send + Sync>;
```

**Behavior contract (each numbered point is a testable requirement):**

- **R1 (single-flight).** If `get(k, work)` is called N times concurrently with
  the same `k`, `work` is invoked **exactly once**. The other N-1 calls
  attach to the same in-flight worker.

- **R2 (fan-out).** All N callers (the worker's creator plus the N-1 attachers)
  receive the same `Ok(Arc<V>)` once the worker completes successfully. The
  payload `V` is never cloned — only the `Arc` is cheaply incremented.

- **R3 (error fan-out).** If `work` returns `Err(e)`, all N callers receive
  `Err(CoalesceError::Inner(e))`. The `DynError` must be cheaply cloneable
  (that's why it's an `Arc`).

- **R4 (negative cache on Inner error).** When `work` returns `Err`, the worker
  installs a negative-cache entry for the key with expiry `now + neg_cache_ttl`.
  Subsequent `get(k, ...)` calls within this window return
  `Err(CoalesceError::NegativeCached)` **without running `work` and without
  acquiring a semaphore permit**.

- **R5 (negative cache expiry).** After `neg_cache_ttl` has elapsed, the next
  `get(k, ...)` runs `work` fresh and may succeed or fail again.

- **R6 (key isolation).** Different keys never coalesce. Concurrent calls with
  N distinct keys must invoke `work` N times (assuming the semaphore allows).

- **R7 (semaphore bound).** The number of concurrently-running worker bodies
  is at most `max_inflight`. Callers that arrive while the semaphore is
  saturated wait on `acquire_owned().await`.

- **R8 (cancellation-safe single-flight).** If the caller that initially
  triggered the worker is cancelled (its `get` future is dropped), the worker
  **must still complete**. Other attachers, and any subsequent fresh callers,
  must observe the work's natural outcome. No leaked map entries. No permit
  leaks. (This is the bug Discord's blog explicitly flagged — getting this
  wrong is the difference between "fancy demo" and "shippable.")

- **R9 (no work on attach).** If `try_attach` succeeds (an in-flight entry
  exists for the key), the call must **not** acquire a semaphore permit and
  must **not** invoke `work`.

- **R10 (cleanup on completion).** When the worker completes (success or
  error), the in-flight map entry for `key` must be removed before the worker
  task ends. On error, this is the same critical section that inserts the
  negative-cache entry.

- **R11 (late-subscriber correctness).** A caller that arrives *after* the
  worker has removed its in-flight entry but *before* the next caller installs
  a fresh entry must observe one of two consistent behaviors:
  (a) starts a fresh worker, or
  (b) reads from a positive cache (not required in this version).
  In v1, (a) is the correct behavior — see test
  `late_subscriber_after_completion_runs_fresh` in §10.

### 3.4 Introspection

```rust
pub fn inflight_count(&self) -> usize;
```

Returns the current number of in-flight map entries. Used by the API tier for
backpressure decisions. Cheap (one mutex lock + `HashMap::len`).

You may also expose:

```rust
pub fn available_permits(&self) -> usize;   // optional
```

—forwarding to `Semaphore::available_permits()`. Both are read-only and safe
to call concurrently.

### 3.5 Error type

```rust
#[derive(Debug, Clone)]
pub enum CoalesceError {
    NegativeCached,
    SemaphoreClosed,
    SubscriberDropped,
    Inner(DynError),
}
```

- `NegativeCached` — key has a live neg-cache entry.
- `SemaphoreClosed` — `acquire_owned()` returned `Err` (only happens if you
  closed the semaphore deliberately; not exercised in v1 but the variant
  should exist).
- `SubscriberDropped` — the underlying broadcast channel returned a closed
  error before publishing a value. This shouldn't happen with `watch` if your
  worker always publishes before dropping `tx`, but the variant exists as a
  defensive path.
- `Inner(DynError)` — the user's `work` future returned `Err`.

Must implement `std::error::Error` and `Display`. Must be `Clone` (so it can
fan out to N subscribers without re-allocating).

---

## 4. Concurrency primitives — what to use and why

You will need to pick primitives. These are the right choices; deviate only
with a clear reason and let me know.

| Need | Use | Why |
|---|---|---|
| Inflight + neg-cache map storage | `Arc<Mutex<State>>` (std `Mutex`, **not** `tokio::sync::Mutex`) | Critical sections are O(map-op) and **never `.await`**. std mutex is faster and simpler than the async variant. |
| Fan-out of the eventual result | `tokio::sync::watch::channel::<Option<Result<Arc<V>, CoalesceError>>>` | `watch` retains the last value, so subscribers that attach **between** `send` and `tx.drop()` still read the value. `broadcast` has a subscribe-after-send → `Closed` race; `watch` does not. |
| Bounded concurrent worker count | `Arc<tokio::sync::Semaphore>` + `acquire_owned().await` | Owned permits release on drop, which makes worker-task lifetime management trivial. |
| Spawning the worker | `tokio::spawn` (synchronous call) | Crucially, `spawn` is **not** an `.await` point. The worker task begins *before* the caller can be cancelled, decoupling worker lifetime from caller lifetime. |

**Why `watch<Option<Result<...>>>` and not `oneshot::Receiver<Result<...>>`:**
`oneshot` fires once and has no late-subscriber semantics — a second receiver
attached after the first received would get nothing. `watch` lets every
existing and future-attached receiver see the cached final value as long as
the channel hasn't been fully closed.

**Why `Option<...>` inside the watch value:** the channel needs an initial
value at construction. `None` signals "not yet computed"; `Some(result)`
signals "done". Subscribers `wait_for(|v| v.is_some())` to receive only the
final outcome.

---

## 5. Critical control flow

You will have to discover the exact ordering yourself. To save you a class of
bugs, here is the right *shape* of `get()`:

```text
get(key, work):
  1. Fast attach: lock state, check neg_cache (return Err(NegativeCached) if
     live), check inflight map (return attached rx if present), unlock.
     If attached, await on rx, return result.

  2. Acquire permit:   permit = sem.acquire_owned().await
     (No map mutation yet — cancellation here is clean.)

  3. Install-or-attach atomically:
       lock state
         if inflight.contains(&key):
           install_outcome = AttachExisting(existing_rx.clone())
         else:
           tx, rx = watch::channel(None)
           inflight.insert(key.clone(), Inflight { rx: rx.clone() })
           install_outcome = WeCreated(tx, rx)
       unlock

  4. match install_outcome:
       AttachExisting(rx):
         drop(permit)    // we didn't start work
         await on rx; return result

       WeCreated(tx, rx):
         // Spawn the worker. This is SYNCHRONOUS — no await.
         tokio::spawn(async move {
           let _permit = permit;        // released on task end
           let result  = work_fut.await;
           let published = result.into_coalesce_result();   // Result<Arc<V>, CoalesceError>
           let _ = tx.send(Some(published.clone()));
           // Cleanup: lock state, remove inflight[key], maybe insert neg_cache.
         });
         await on rx (our own copy); return result
```

The two non-obvious safety properties of this shape:

1. **The permit is acquired before the map mutation.** This means if
   `acquire_owned().await` is cancelled, no map state has changed — no leak.
2. **The worker is spawned synchronously, before any further `.await`.** This
   means the worker is "live" the moment we decide to start it; subsequent
   cancellation of the caller cannot abort the worker.

Get both of those wrong and you have either a permit leak (key gets stuck
forever) or work that silently doesn't run (callers wait forever on a
receiver that will never publish).

---

## 6. Cancellation safety — the contract you must uphold

Annotate every `.await` in your `get` implementation and prove the
cancellation behavior is correct. This is the table you should be able to
fill in:

| `.await` point in `get` | What is held when suspended | What happens if caller drops here | Leak? |
|---|---|---|---|
| `try_attach` (no await) | mutex briefly | n/a | no |
| `sem.acquire_owned().await` | nothing in map | permit not yet acquired; clean drop | no |
| install critical section (no await) | mutex briefly | n/a | no |
| `recv` on existing rx (attach path) | only the `Receiver` | rx dropped; worker and other subscribers continue | no |
| `tokio::spawn(...)` | synchronous | spawn happens before any await; worker independent of caller | no |
| `recv` on own rx (create path) | only the `Receiver` | rx dropped; worker continues, publishes, cleans up | no |

If your design has a row where the answer is "yes, leak" or "depends" — stop
and redesign. There are no acceptable leak conditions in this primitive.

---

## 7. Edge cases you must handle correctly

- **All callers cancel after worker starts.** Worker still completes. Cleanup
  block still runs. Map and semaphore are both back to a clean state.
- **Worker panics.** The `tokio::spawn`'d task panics. The `tx` is dropped
  without a `Some(...)` value. Any waiting `recv()` will get the
  `SubscriberDropped` error (or whatever you map `watch::error::RecvError`
  to). The map entry will be **leaked** unless you protect cleanup with a
  panic-safe mechanism. **For v1, document this as a known limitation** —
  panic-safe cleanup needs either `catch_unwind` or a `Drop` guard on a
  cleanup struct, both of which add complexity. Add the guard only if you
  feel confident.
- **`work()` returns a future that itself panics.** Same as above — the spawned
  task panics. Same v1 disposition.
- **The user passes a `work` closure that never resolves.** That's their
  problem; the Coalescer doesn't enforce timeouts. Document this.
- **A negative-cache entry exists, but the work would now succeed.** Tough.
  Callers within the TTL window see `NegativeCached` regardless. This is the
  whole point of the negative cache. Production code should use a short
  jittered TTL.
- **`neg_cache` grows unboundedly under workloads with many failing keys.**
  Known v1 limitation. Production hardening: cap with LRU, see §13.

---

## 8. The data structures

You should derive these yourself, but here is the schema you'll end up with:

```rust
type WatchVal<V> = Option<Result<Arc<V>, CoalesceError>>;

struct Inflight<V> {
    rx: watch::Receiver<WatchVal<V>>,
}

struct State<K, V> where K: Eq + Hash {
    inflight:  HashMap<K, Arc<Inflight<V>>>,
    neg_cache: HashMap<K, Instant>,  // Instant = expiry time
}
```

Why `Arc<Inflight<V>>` and not just `Inflight<V>`: lets you clone the
inflight handle out of the map under the lock and drop the lock before
awaiting on the receiver. It also lets the worker hold its own handle if you
want it to.

Why expiry-as-`Instant` and not `(insert_time, ttl)`: cheaper compare at
read time (one `now > exp` check, no arithmetic).

---

## 9. Non-functional requirements

| Property | Target | How to verify |
|---|---|---|
| Lock-held duration | Under microseconds for any single critical section | Code inspection — no `.await` inside the `state` mutex. |
| Memory per in-flight key | < 1 KB (mostly the watch channel buffers) | Implicit; nothing to test directly. |
| Allocation per attach (cache hit path) | One `Arc::clone` for `Inflight` + a watch::Receiver clone | Code inspection. |
| Concurrency safety | `Coalescer<K, V>: Send + Sync` | `static_assert` via `fn _check_sync<T: Send + Sync>() {} _check_sync::<Coalescer<String, u64>>();` in a hidden test. |
| Test wall-time | Full test suite < 2 seconds | Just run it. Long-sleeping tests use `tokio::time::pause`/`advance` if needed (not required for v1). |

---

## 10. Test plan — the suite you must produce

Tests live in `tests/coalescer.rs` (an integration test crate). All tests use
`#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`. Each test maps
to one or more requirements from §3.3.

| Test name | Verifies (requirements) | Shape |
|---|---|---|
| `single_flight_same_key_runs_work_once` | R1, R2 | Spawn 100 concurrent `get("k", work)` calls where `work` increments a counter and returns `42`. Assert every call returns `Ok(Arc::new(42))` and `counter == 1`. |
| `different_keys_do_not_coalesce` | R6 | Spawn 10 concurrent `get("k{i}", ...)` calls (i=0..10). Each `work` returns `i`. Assert `counter == 10` and results match. |
| `error_fans_out_and_negative_caches` | R3, R4, R5 | Spawn 20 concurrent calls for a key whose `work` returns `Err`. Assert (a) every call gets `Err(Inner(_))`, (b) work ran exactly once, (c) a subsequent call within the TTL returns `NegativeCached` and does NOT run work, (d) after sleeping past the TTL, work runs again and succeeds. |
| `semaphore_bounds_concurrent_work` | R7 | Construct with `max_inflight = 2`. Spawn 6 calls on 6 distinct keys; each `work` increments an `inflight` counter, sleeps, decrements. Track the peak. Assert peak ≤ 2. |
| `worker_completes_even_if_caller_dropped` | R8 | Single caller. Wrap `get` in `tokio::time::timeout(5 ms, ...)`. The work sleeps 50 ms and increments a counter. Assert the timeout expires (Err(Elapsed)) and that, 120 ms later, the counter is 1. (This is the cancellation-safety test — most homemade coalescers fail it.) |
| `late_subscriber_after_completion_runs_fresh` | R10, R11 | First `get("k", ...)` returns 11. Sleep 20 ms to let cleanup happen. Second `get("k", ...)` returns 22. Assert `counter == 2`. |

Test scaffolding you'll want:

```rust
fn err(s: &str) -> DynError {
    Arc::new(std::io::Error::new(std::io::ErrorKind::Other, s.to_string()))
}
```

**Pass criteria**: `cargo test --release` is green on a 4-core machine. All
six tests deterministic over at least 100 consecutive runs (use
`cargo test -- --test-threads=1` if you have any non-determinism).

---

## 11. Definition of done

The implementation is **done** when, all at once:

1. `cargo build --release` succeeds with **zero warnings**. Use
   `#![deny(warnings)]` while iterating to enforce this.
2. `cargo clippy --all-targets -- -D warnings` is green.
3. `cargo fmt --check` is clean.
4. All six tests in §10 pass at least 100 times in a row:
   `for i in {1..100}; do cargo test --release || break; done`
5. Your `get` function has every `.await` annotated with a comment giving the
   cancellation-safety reasoning (or equivalent: a doc-comment table like §6).
6. The public API is exactly the surface listed in §3 — no extra public
   methods, no extra public types. Internal helpers may exist but should not
   be `pub`.
7. No `unsafe`. No external crates beyond `tokio`.

---

## 12. Common pitfalls — read this BEFORE you start coding

Each of these has bitten people implementing this exact primitive:

- **Using `tokio::sync::Mutex` for the state map.** Wrong choice. Critical
  sections are short and never `.await`; you want `std::sync::Mutex`.
- **Holding the mutex across `.await`.** Catastrophic. Causes deadlocks and
  is the single most common bug pattern. If you find yourself wanting to
  hold the lock across an await, restructure.
- **Acquiring the permit *after* mutating the map.** Causes leaks: if
  `acquire_owned()` is cancelled, your map already has an entry that no
  worker will ever clean up. Acquire FIRST.
- **Spawning the worker after an `.await`.** Caller cancellation between the
  await and `spawn` aborts the work without removing the map entry. Spawn
  before any further await.
- **Using `broadcast` instead of `watch`.** Subscribers attached after the
  one `send` get a `Closed` error. `watch` retains the last value; `broadcast`
  does not.
- **Forgetting to remove the in-flight entry in the worker's cleanup.**
  Causes the second caller for the same key (after the first completes) to
  attach to a dead receiver, leak the entry forever, or both.
- **Not cloning `Arc<V>` correctly.** If you ever publish `Result<V, _>`
  instead of `Result<Arc<V>, _>`, you'll fail single-flight because `V`
  isn't `Clone`-able by design.
- **Letting `neg_cache_ttl = Duration::ZERO` slip through tests.** Some test
  designs accidentally pass zero, which means "everything is negative-cached
  forever" depending on `Instant` resolution. Always use ≥ 100 ms in tests.

---

## 13. Out of scope for v1 (Day 4+ / production hardening)

These are intentionally **not** in the v1 spec. Do not add them now. They
exist for reference so you don't accidentally over-engineer.

- LRU-bounded `neg_cache` with size cap.
- Per-key concurrency limits (in addition to the global semaphore).
- Jittered negative-cache TTL.
- Metrics — `hit / miss / coalesced-fanout / neg-cache-hit / semaphore-wait-ns`.
- Per-key TTLs (different keys have different "freshness").
- Positive cache (small `HashMap<K, (Arc<V>, Instant)>` with ~10 ms TTL) to
  close the late-subscriber-races-the-cleanup window.
- Panic-safe cleanup via a `Drop` guard or `catch_unwind`.
- Tracing spans wrapped around the work future.

---

## 14. References

- Topic file (full HLD + an existing reference implementation you may consult
  AFTER you've written your own and want to compare):
  `topics/2026-06-07-discord-message-store-cassandra-scylladb-rust.md`,
  Day 3 section, lines ~248-665.
- Tokio docs: `tokio::sync::watch`, `tokio::sync::Semaphore`, `tokio::spawn`.
- Cancellation safety in tokio (highly recommended read):
  https://tokio.rs/tokio/topics/shutdown — section on cancellation-safe
  primitives explains why `tokio::select!` is dangerous around non-cancel-safe
  futures.
- The "single-flight" pattern, originally from Go's `golang.org/x/sync/singleflight`.
  Same problem, simpler language. Skim the Go source as a sanity check.

---

## 15. Suggested order of work

If you implement linearly, this order minimizes wasted effort:

1. Set up the Cargo project. Verify `cargo test` runs an empty test.
2. Add the error type and verify it compiles.
3. Add the `Coalescer` struct, `new()`, and `inflight_count()`. Leave `get()`
   as a `todo!()`. Write the trivial "construct one and assert
   `inflight_count() == 0`" test. Get it green.
4. Implement `get()` for the **no-contention, no-cancellation** path only:
   - acquire permit
   - install entry
   - spawn worker
   - await own receiver
   - cleanup
   Write the `single_flight_same_key_runs_work_once` test. Get it green.
5. Add the attach path (R1, R2). Same test should now actually exercise
   single-flight (counter ends at 1). Get it green.
6. Add the error path (R3, R4, R5). Write `error_fans_out_and_negative_caches`.
   Get it green.
7. Add the `try_attach` neg-cache check. Re-verify R4.
8. Write `different_keys_do_not_coalesce`. Should pass already; if not,
   you've probably keyed on something other than the user's key.
9. Write `semaphore_bounds_concurrent_work`. If it fails, your permit
   acquisition is in the wrong place.
10. Write `worker_completes_even_if_caller_dropped`. **This is the test most
    likely to expose a real bug.** If it fails, study §5 and §6 carefully —
    your spawn or your awaits are in the wrong order.
11. Write `late_subscriber_after_completion_runs_fresh`. If it fails, your
    cleanup isn't removing the in-flight entry.
12. Run the full suite 100x. Fix any flakiness.
13. `clippy`, `fmt`, `deny(warnings)`. Done.

Expected effort: **4–6 focused hours** if you stay disciplined and don't
chase scope. If you're at hour 8, ping me — there's almost certainly a
design issue worth talking through rather than grinding.

---

## 16. When to ask for help (and how)

Reach out if any of these happen:

- A test passes once and fails on rerun. (Flakiness = real bug; don't ignore.)
- You find yourself wanting to add a third concurrency primitive.
- You find yourself wanting `unsafe`.
- You can't articulate, in one sentence, why a specific `.await` is cancel-safe.
- The cancellation test fails and you've stared at it for >20 minutes.

For each of those, tell me:
1. The exact failing test name + the assertion that fired.
2. The relevant 20-line code excerpt.
3. What you've already tried.

That's enough to bisect quickly. Good luck.

# Advanced Database Systems (Winter 2026) — Homework 4

Complete Java implementation, automated correctness tests, and benchmark evaluation for **Homework 4** (custom transaction management, SQL isolation levels, deadlock avoidance, atomic lock acquisition, and wait-for graph deadlock resolution), built inside the starter repository `adb_2024_task_4`.

> **Environment:** macOS, OpenJDK 27.0.1, raw benchmark data saved in [`results/hw4_results.csv`](results/hw4_results.csv).

---

## Project Structure

```text
adb_2024_task_4/
├── src/
│   ├── ToyExample.java                     # Original starter example (untouched)
│   └── adb_homework_4/
│       ├── LockingTable.java               # Table, Semaphore 2PL (Task 1) & protocol runner (Tasks 1–4)
│       ├── Transaction.java                # Base transaction: txId, timestamps, abort flag, atomic lock counts
│       ├── Writer.java                     # Writer supporting Tasks 1–4, before-images & reverse-order rollback
│       ├── Reader.java                     # Dual-scan Reader checking dirty/non-repeatable reads + abort/retry
│       ├── LockProtocol.java               # Enum: STANDARD_2PL, WOUND_WAIT_OLD, WOUND_WAIT_YOUNG, ATOMIC_ACQUIRE, WAIT_FOR_GRAPH
│       ├── WaitStrategy.java               # Enum: 5 backoff/sleep strategies for Task 3
│       ├── LockManager.java                # Mutex-protected lock manager for Tasks 2, 3, and 4
│       ├── WaitForGraph.java               # Directed WFG with iterative 3-color DFS cycle detection (Task 4)
│       ├── AbortException.java             # Lightweight stackless exception for cooperative abort unwinding
│       ├── CorrectnessTests.java           # 14 automated unit + concurrency integrity tests
│       └── BenchmarkSuite.java             # CLI runner for --task1, --task2, --task3, --task4, --all
├── results/
│   └── hw4_results.csv                     # Full measured results from BenchmarkSuite --all
└── README.md                               # This report & documentation
```

---

## Compile & Run

```bash
# 1. Compile (replace javac/java path if JDK is on your PATH)
mkdir -p bin
javac -d bin src/adb_homework_4/*.java src/ToyExample.java

# 2. Run automated correctness tests (14/14 checks)
java -cp bin adb_homework_4.CorrectnessTests

# 3. Run individual benchmark suites or everything
java -Xmx4g -cp bin adb_homework_4.BenchmarkSuite --task1
java -Xmx4g -cp bin adb_homework_4.BenchmarkSuite --task2
java -Xmx4g -cp bin adb_homework_4.BenchmarkSuite --task3
java -Xmx4g -cp bin adb_homework_4.BenchmarkSuite --task4
java -Xmx4g -cp bin adb_homework_4.BenchmarkSuite --all

# 4. Run LockingTable directly (edit isolation_level / protocol in main())
java -Xmx4g -cp bin adb_homework_4.LockingTable
```

> **Note on starter bugs fixed:**
> - **Thread pool size (`LockingTable.java`):** Changed `newFixedThreadPool(numTasks)` to `numTasks + (runReader ? 1 : 0)` so the `Reader` actually executes concurrently with all `Writer`s instead of queuing behind them.
> - **Reader permit count (`LockingTable.java`):** Set `Semaphore(numTasks + 1, true)` so the `Reader` and all `numTasks` writers can hold shared read locks simultaneously.
> - **Tuple ID `0` (`Writer.java`):** Pre-filled `ids_to_update` with `-1` so tuple `0` is no longer permanently excluded by default zero initialization.
> - **Reader telemetry (`Reader.java`):** Fixed missing `last_stop = stop;` update and capped stored anomaly sample lists at 1,000 objects while counting exact `totalUncommitted` / `totalNonRepeatable` totals (preventing OOM in `READ_UN_COMMITED`).
> - **Before-image rollback (`Writer.java`):** Actually populates `beforeImages` alongside `updatedTids`, restores in **reverse order** while still holding write locks, and clears both lists + lock tracking.

---

## Task 1: Getting Familiar with the Infrastructure

### 1a) All Four SQL Isolation Levels (`5,000,000` tuples, `10` writers, `100` updates/task, `ADDITIONAL_WRITE_COST = 10 ms`)

| Isolation Level | Total (ms) | Writers (ms) | Reader Runs | Reader Avg (ms) | Dirty Reads | Non-Repeatable | Finished | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `READ_UN_COMMITED` | 1,234 | 1,232 | 93 | 13.2 | **94,766** | **458** | 10/10 | OK |
| `READ_COMMITED` | 1,381 | 1,214 | 1 | 1,380.0 | **0** | **8** | 10/10 | OK |
| `REPEATABLE_READ` | 15,056 | 15,056 | 0 | 0.0 | **0** | **0** | 3/10 | **DEADLOCK** |
| `SERIAL` (`USE_TABLE_LOCKS`) | 12,198 | 12,164 | 2 | 6,098.5 | **0** | **0** | 10/10 | OK |

**How locking ensures each isolation level:**
- **`READ_UN_COMMITED`:** No locks at all. Writers modify tuples freely and the Reader reads without waiting — hence fast scans (13.2 ms), but both dirty reads (94,766) and non-repeatable reads (458) occur.
- **`READ_COMMITED`:** Writers hold exclusive row write locks until `COMMIT` (preventing dirty reads — `0` observed!). The Reader acquires a short shared lock (`1` semaphore permit), reads the tuple, and **immediately releases it**. Between Pass 1 and Pass 2 a Writer can commit an update, producing non-repeatable reads (`8` observed!).
- **`REPEATABLE_READ`:** Strict 2-Phase Locking (2PL). Both Writers and Reader hold all acquired locks until the end of the transaction (Reader releases read locks only during Pass 2 after re-reading). This eliminates dirty reads and non-repeatable reads, **but does not prevent deadlocks** (`3/10` committed before the 15 s timeout).
- **`SERIAL` (`USE_TABLE_LOCKS`):** A single FIFO table semaphore (`new Semaphore(1, true)`) serializes every Reader and Writer completely. Zero anomalies and zero deadlocks, but writers take **~10× longer** (`12,198 ms` vs. `1,234 ms`).

### 1b) Smallest Number of Writer Tasks Without Deadlocks (`REPEATABLE_READ`, `STANDARD_2PL`)

- **With `Reader` + `Writer` (`5,000,000` tuples, `q/t ∈ {50, 100, 200}`):** **Even `1` writer + `1` reader deadlocks (`0/1`)**! Why: the Reader scans `0 → 5M` holding shared read locks on `[0, r)`, while a single Writer updates random tuples — as soon as the Writer holds `tid > r` and requests `tid < r`, and the Reader advances to `tid > r`, a 2-node `Reader ↔ Writer` cycle forms immediately.
- **Writers only (no Reader, `1,000` tuples, `50` q/task, `write = 5 ms`) to isolate Writer–Writer deadlocks:**

| `numTasks` | Total (ms) | Finished | Status |
|---:|---:|---:|---|
| 1 | 300 | 1/1 | OK |
| 2 | 328 | 2/2 | OK |
| 3 | 619 | 3/3 | OK |
| 4 | 8,016 | 1/4 | **DEADLOCK** |
| 6 | 8,040 | 0/6 | **DEADLOCK** |

With writers only at `1,000` tuples / `50` updates per task, **`numTasks = 3`** was the largest deadlock-free run (deadlocks appear reliably from `numTasks = 4` upward).

---

## Task 2: Deadlock Avoidance (Timestamp Protocol)

Implemented in `LockManager.java` using two timestamp-based preemption protocols (strict 2PL, `REPEATABLE_READ`):
1. **`WOUND_WAIT_OLD` (Favor Old):** Smaller `timestamp` wins. When an older transaction requests a lock held by a younger transaction, it immediately **wounds** (requests abort of) the younger holder and waits for its rollback. A younger requester always waits for an older holder. Original timestamps are preserved across restarts → **strictly starvation-free** (the oldest transaction can never be wounded).
2. **`WOUND_WAIT_YOUNG` (Favor Young):** Larger `timestamp` wins. When a younger transaction requests a lock held by an older transaction, it immediately wounds the older holder. Wait edges only point `older → younger`, so cycles are impossible. *(Note: in a closed batch, keeping initial timestamps lets the youngest writer finish first without ping-pong; in an open stream where new transactions arrive continuously, favoring younger can **starve** older transactions indefinitely.)*

### Synchronization & Correctness Argument
- **Single lock-manager mutex (`ReentrantLock(true)`):** Conflict checks, timestamp comparisons, wound flags, and `Condition.signalAll()` wakeups execute atomically — preventing TOCTOU races and lost wakeups.
- **Cooperative cancellation (inspired by `ToyExample.java`):** Only the **owning** thread mutates its `myReadLocks`, `myWriteLocks`, `beforeImages`, and `updatedTids`. A wounding thread only sets `victim.abortRequested = true` and signals `victim.waitingCondition`. This prevents `ConcurrentModificationException` and double-release bugs.
- **Atomic commit-vs-wound check (`tryCommitWriteLocks`):** Under the mutex, the committing thread checks `!isAbortRequested()`, sets `comitted = true`, and releases all locks atomically. A wound either happens before commit (causing full rollback) or never happens (locks already freed).
- **Reverse-order rollback:** Before-images are restored from `size-1` down to `0` **while all write locks are still held**, then locks are released. No other transaction can ever observe partially rolled-back state.

### Benchmark Comparison (`5M` tuples, `10` writers, `100` q/task, `write = 10 ms`)

| Variant | Total (ms) | Writers (ms) | Reader Runs | Reader Avg (ms) | Dirty | Non-Rep | Aborts | Max Abr/Tx | Fin |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `SERIAL` (Task 1) | 12,262 | 12,227 | 2 | 6,131.0 | 0 | 0 | 0 | 0 | 10/10 |
| `REPEATABLE_READ` (Task 1) | 15,056 | 15,056 | 0 | 0.0 | 0 | 0 | 0 | 0 | 3/10 (DL) |
| **`WOUND_WAIT_OLD`** | **1,480** | **1,388** | 2 | **740.0** | 0 | 0 | 19 | 2 | 10/10 |
| **`WOUND_WAIT_YOUNG`** | **1,332** | **1,229** | 1 | 1,331.0 | 0 | 0 | 1 | 1 | 10/10 |

Both variants achieve **0 dirty reads**, **0 non-repeatable reads**, **0 deadlocks**, and are **8.3×–9.2× faster than `SERIAL`**!

**High-contention (`2,000` tuples, `10` writers + Reader, `80` q/task, `write = 5 ms`):**
- `WOUND_WAIT_OLD`: `3,673 ms`, 2 reader runs, `54` aborts (`max = 11`/tx), `10/10 OK`.
- `WOUND_WAIT_YOUNG`: `3,377 ms`, 1 reader run, `50` aborts (`max = 15`/tx), `10/10 OK`.

---

## Task 3: Atomic Lock-Acquisition Phase (Conservative 2PL)

Each Writer attempts to acquire **all** `ids_to_update` write locks up front (`LockManager.tryAcquireAllWriteLocks`) without blocking. On the very first conflict, it immediately releases **all** locks acquired so far in reverse order, sleeps according to `WaitStrategy`, and retries. Once all locks are held, Phase 2 executes all updates with zero conflicts, zero aborts, and zero deadlocks.

### 3a) Waiting Strategies Comparison (`2,000` tuples, `10` writers, `80` q/task, `write = 5 ms`, no Reader)

| `WaitStrategy` | Total (ms) | Aborts | Status |
|---|---:|---:|---|
| `FIXED_SHORT` (5 ms) | **4,457** | 0 | 10/10 OK |
| `RANDOM_UNIFORM` ([1, 20] ms) | **4,457** | 0 | 10/10 OK |
| `FIXED_LONG` (25 ms) | 4,497 | 0 | 10/10 OK |
| `EXPONENTIAL_JITTER` (2 ms → 100 ms) | 4,537 | 0 | 10/10 OK |
| `LINEAR_BACKOFF` (`attempt * 2` ms → 100 ms) | 4,565 | 0 | 10/10 OK |

At moderate contention, all five strategies finish within **~2.4%** of each other (`4,457–4,565 ms`), because total runtime is dominated by serialized write execution (`10 × 80 × 5 ms = 4,000 ms`).

### 3b) Task 2 vs. Task 3 Across `numQueriesPerTask` (`2,000` tuples, `10` writers, `write = 3 ms`, no Reader)

| `numQueriesPerTask` | `WOUND_WAIT_OLD` (ms / aborts) | `WOUND_WAIT_YOUNG` (ms / aborts) | `ATOMIC_ACQUIRE` (ms / aborts) |
|---:|---:|---:|---:|
| 25 | **234 ms** / 5 | 266 ms / 6 | 493 ms / 0 |
| 50 | 1,003 ms / 19 | **913 ms** / 19 | 1,061 ms / 0 |
| 100 | **3,316 ms** / 54 | 3,453 ms / 59 | 3,873 ms / 0 |
| 200 | **7,282 ms** / 94 | 7,290 ms / 90 | 7,616 ms / 0 |

- **`WOUND_WAIT_OLD` / `YOUNG` consistently beat `ATOMIC_ACQUIRE`**, especially at small `numQueriesPerTask` (`234 ms` vs. `493 ms` at `q=25`), because Writers execute non-conflicting updates in parallel and don't wait to acquire every lock before starting.
- As `numQueriesPerTask` grows, rollback/abort work rises steeply for Task 2 (`5 → 94` aborts), narrowing the gap with Task 3 (`7,282` vs. `7,616 ms` at `q=200`), which never wastes time undoing partial updates.
- **With `Reader` on `5,000,000` tuples (`10` writers, `100` q/task, `write = 10 ms`):** `ATOMIC_ACQUIRE` completed in **`7,437 ms`** with **`96` Reader scans**, `0` dirty, `0` non-repeatable, `0` aborts (slower than Task 2's `1,332–1,480 ms` because Writers wait for the Reader to finish scanning before all 100 locks are simultaneously free).

---

## Task 4: Deadlock Resolution via Wait-For Graph (WFG)

Implemented in [`WaitForGraph.java`](src/adb_homework_4/WaitForGraph.java) and integrated into [`LockManager.java`](src/adb_homework_4/LockManager.java).

### Required Design Answers
1. **Wait-For Graph & Cycle Detection:**
   - **(a) Nodes:** Active `Transaction` instances keyed by globally unique `txId`. Added when a transaction first acquires or waits on a lock; removed immediately upon commit or completed rollback.
   - **(b) Edges:** **Uni-directional** directed edges `waiter → holder` meaning *"waiter is blocked waiting on a conflicting lock held by holder"*. Drawn whenever a lock request must block (including edges to all conflicting shared-lock holders). Removed when the waiter acquires the lock, when the waiter is aborted, or when the holder releases all locks / rolls back. Self-loops are ignored.
   - **(c) Who checks when:** Event-driven **incremental 3-color iterative DFS** (`WHITE`/`GRAY`/`BLACK` with an explicit active DFS path list) invoked by the lock manager inside `handleConflictLocked()` whenever a transaction adds wait edges. Because the graph is kept acyclic before each insertion, any new cycle **must** pass through the newly blocked `requester`, catching deadlocks in microseconds rather than waiting for timeouts.
2. **Decision Component (Victim Selection — `LockManager.selectVictim`):**
   - Excludes starvation-protected transactions (`abortCount ≥ STARVATION_THRESHOLD = 3`) whenever another candidate exists in the cycle.
   - Protects the **oldest active transaction** (lowest `timestamp`) whenever `≥ 2` eligible candidates exist.
   - Among remaining candidates, picks the **minimum rollback cost**: `heldWriteCount * 10` for writers, `1 + heldReadCount / 250_000` for readers (ties broken by youngest timestamp).
3. **Abort & Rollback Mechanism:**
   - Victim's outgoing WFG edges are cleared immediately (breaking the cycle at once), `victim.requestAbort()` is set, and `victim.waitingCondition.signalAll()` wakes it immediately.
   - The victim unwinds via `AbortException`, restores all `beforeImages` in reverse order while holding its write locks, releases all locks (removing its WFG node & incoming edges), applies exponential jitter backoff, and retries.
4. **Starvation Avoidance:**
   - Preserves original `timestamp` across restarts for both Writers and aborted Readers (Reader gets a fresh timestamp and resets `abortCount = 0` only after **committing** a scan, so a looping Reader cannot permanently monopolize "oldest" status).
   - Combined with `STARVATION_THRESHOLD = 3` and oldest-transaction protection, every transaction makes bounded progress and commits.
5. **Implementation & Testing Plan (`CorrectnessTests.java`):**
   - Built bottom-up: (1) standalone `WaitForGraph` unit tests (empty, self-loop, diamond DAG, 2-cycle, 3-cycle, edge/node removal), (2) victim selection & starvation-protection test, (3) rollback before-image restoration & leak test, (4) deterministic cross-lock 2-writer deadlock tests for all 4 protocols, (5) high-contention concurrent stress tests (`12` writers + `Reader`, `80` q/task on `150` tuples) asserting 0 dirty reads, 0 non-repeatable reads, 0 leaked locks, and empty final WFG. All **14/14 tests pass**.

### Benchmark & Head-to-Head Comparison

**Standard `5,000,000` tuples (`10` writers + Reader, `100` q/task, `write = 10 ms`):**
- `WAIT_FOR_GRAPH`: **`4,593 ms`** (`writers: 4,462 ms`), `2` Reader runs (`2,296 ms` avg), `0` dirty, `0` non-repeatable, `23` aborts (`max = 3`/tx), `10/10 OK`.

**High-contention head-to-head (`2,000` tuples, `10` writers + Reader, `100` q/task, `write = 5 ms`):**

| Protocol | Total (ms) | Reader Runs | Dirty | Non-Rep | Aborts | Max Abr/Tx | Fin | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `SERIAL` | 6,162 | 29 | 0 | 0 | 0 | 0 | 10/10 | OK |
| `WOUND_WAIT_OLD` | **5,373** | 3 | 0 | 0 | 66 | 18 | 10/10 | OK |
| `WOUND_WAIT_YOUNG` | 5,687 | 1 | 0 | 0 | 81 | 22 | 10/10 | OK |
| `ATOMIC_ACQUIRE` (Exp.) | 60,007 | 2,156,938 | 0 | 0 | 0 | 0 | **9/10** | **STARVED** |
| **`WAIT_FOR_GRAPH`** | 5,700 | 2 | 0 | 0 | **37** | **14** | 10/10 | OK |

### Key Takeaways
- **`WAIT_FOR_GRAPH` cuts aborts nearly in half** compared to timestamp avoidance (`37` vs. `66–81` aborts; `max 14` vs. `18–22`/tx), because it only aborts on **actual** cycles instead of speculative timestamp conflicts.
- **`WOUND_WAIT_OLD`** achieved the best total latency in both 5M-tuple (`1,480 ms`) and high-contention (`5,373 ms`) runs while remaining strictly starvation-free.
- **`ATOMIC_ACQUIRE` starved the 10th writer** under the tiny `2,000`-tuple + fast-`Reader` workload: the Reader scanned the entire table in `< 0.03 ms` (`2.15M` scans!), repeatedly blocking the sleeping Writer's non-blocking `tryAcquireAll`. This highlights the classic trade-off of non-blocking conservative locking without reader admission control/fairness.

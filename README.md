# Advanced Database Systems (Winter 2026) — Homework 4

Complete Java implementation, automated correctness tests, and benchmark evaluation for **Homework 4** (custom transaction management, SQL isolation levels, deadlock avoidance, atomic lock acquisition, and wait-for graph deadlock resolution), built inside the starter repository `adb_2024_task_4`.

> **Environment:** all numbers below come from one run of `BenchmarkSuite --all` on the final code (Linux, 4 cores, OpenJDK 21). Raw data: [`results/hw4_results.csv`](results/hw4_results.csv). Absolute times vary by machine; the comparisons between protocols are what matter.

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
│       ├── CorrectnessTests.java           # 15 automated unit, concurrency and starvation tests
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

# 2. Run automated correctness tests (15/15 checks)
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

| Isolation Level | Total (ms) | Writers (ms) | Reader full runs | Reader Avg (ms) | Dirty Reads | Non-Repeatable | Finished | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `READ_UN_COMMITED` | 1,131 | 1,074 | 17 | 64.1 | **16,680** | **502** | 10/10 | OK |
| `READ_COMMITED` | 1,576 | 1,076 | 1 | 1,539.0 | **0** | **8** | 10/10 | OK |
| `REPEATABLE_READ` | 15,076 | – | 0 | – | **0** | **0** | 0/10 | **DEADLOCK** |
| `SERIAL` (`USE_TABLE_LOCKS`) | 10,618 | 10,440 | 2 | 5,294.5 | **0** | **0** | 10/10 | OK |

Anomalies appear exactly where the level allows them and never where it forbids them. Stronger isolation costs time: `SERIAL` writers take about **10×** longer than `READ_COMMITED`, and `REPEATABLE_READ` does not finish at all.

**How locking ensures each isolation level:**
- **`READ_UN_COMMITED`:** No locks at all. Writers modify tuples freely and the Reader reads without waiting, so it scans fast (17 full runs), but both dirty reads and non-repeatable reads occur.
- **`READ_COMMITED`:** Writers hold exclusive row write locks until `COMMIT` (no dirty reads). The Reader takes a short shared lock (`1` semaphore permit), reads the tuple and **releases it immediately**. A writer can commit between Pass 1 and Pass 2, so non-repeatable reads occur (`8` observed).
- **`REPEATABLE_READ`:** Strict 2PL. Writers hold write locks until commit; the Reader keeps every read lock from Pass 1 until Pass 2 has re-read that tuple. No dirty or non-repeatable reads, **but deadlocks** (`0/10` writers finished before the 15 s timeout).
- **`SERIAL` (`USE_TABLE_LOCKS`):** One FIFO table semaphore (`new Semaphore(1, true)`) runs every Reader and Writer one after another. Zero anomalies and zero deadlocks, but slow.

> "DEADLOCK" in Task 1 means not all writers finished within the timeout (15 s for 1a, 12 s for 1b, 8 s writers-only). Plain 2PL has no deadlock detection, so a stall is the observable symptom.

### 1b) Smallest Number of Writer Tasks Without Deadlocks (`REPEATABLE_READ`, `STANDARD_2PL`)

**With Reader, `5,000,000` tuples, `write = 5 ms`** (cells: writers finished within 12 s):

| updates per writer (q) ↓ / writers → | 1 | 2 | 5 | 10 |
|---|:---:|:---:|:---:|:---:|
| q = 1 | 1/1 | 2/2 | 5/5 | 10/10 |
| q = 2 | 1/1 | 2/2 | 5/5 | 10/10 |
| q = 5 | **0/1** | **1/2** | **4/5** | **8/10** |
| q = 10 | **0/1** | **0/2** | **1/5** | **3/10** |
| q = 50 | **0/1** | **0/2** | **0/5** | **2/10** |
| q = 100 | **0/1** | **0/2** | **0/5** | **0/10** |

**Answer:** with the default `numQueriesPerTask = 100`, **no number of writers is deadlock-free: even 1 writer deadlocks with the Reader**. Every deadlock is Reader ↔ Writer: the Reader holds read locks on the scanned prefix `[0, r)` and waits for a tuple a writer holds, while that writer waits for a tuple inside the prefix. With `q = 1` a writer never waits while holding a lock, so it cannot be part of a cycle; `q ≤ 2` never deadlocked in our runs, from `q = 5` on deadlocks appear.

**Writers only** (no Reader, `1,000` tuples, `50` q/task, `write = 5 ms`) to isolate Writer–Writer deadlocks:

| `numTasks` | Total (ms) | Finished | Status |
|---:|---:|---:|---|
| 1 | 260 | 1/1 | OK |
| 2 | 281 | 2/2 | OK |
| 3 | 536 | 3/3 | OK |
| 4 | 8,012 | 1/4 | **DEADLOCK** |
| 6 | 8,018 | 0/6 | **DEADLOCK** |

Without the Reader, **3 writers** was the largest deadlock-free setting; deadlocks appear from 4 writers on.

---

## Task 2: Deadlock Avoidance (Timestamp Protocol)

Implemented in `LockManager.java` using two timestamp-based preemption protocols (strict 2PL, `REPEATABLE_READ`):
1. **`WOUND_WAIT_OLD` (Favor Old):** Smaller `timestamp` wins. When an older transaction requests a lock held by a younger one, it immediately **wounds** (requests abort of) the younger holder and waits for its rollback. A younger requester waits for an older holder. Waits only go young → old, so no cycle. Original timestamps are kept across restarts, so every transaction eventually becomes the oldest: **no starvation**.
2. **`WOUND_WAIT_YOUNG` (Favor Young):** Larger `timestamp` wins. When a younger transaction requests a lock held by an older one, it wounds the older holder. Waits only go old → young, so no cycle. A restarted transaction stays old and can be hit again; the Reader keeps its first (oldest) timestamp in this variant, so it is aborted often.

### Synchronization & Correctness Argument
- **Single lock-manager mutex (`ReentrantLock(true)`):** Conflict checks, timestamp comparisons, wound flags, and `Condition.signalAll()` wakeups execute atomically — preventing TOCTOU races and lost wakeups.
- **Cooperative cancellation (inspired by `ToyExample.java`):** Only the **owning** thread mutates its `myReadLocks`, `myWriteLocks`, `beforeImages`, and `updatedTids`. A wounding thread only sets `victim.abortRequested = true` and signals `victim.waitingCondition`. This prevents `ConcurrentModificationException` and double-release bugs.
- **Atomic commit-vs-wound check (`tryCommitWriteLocks`):** Under the mutex, the committing thread checks `!isAbortRequested()`, sets `comitted = true`, and releases all locks atomically. A wound either happens before commit (causing full rollback) or never happens (locks already freed).
- **Reverse-order rollback:** Before-images are restored from `size-1` down to `0` **while all write locks are still held**, then locks are released. No other transaction can ever observe partially rolled-back state.

- **Aborts are cooperative, not instantaneous:** a wounded writer that is in the middle of its (simulated 10 ms) update notices the wound at its next lock request or at the commit check, and then rolls back. Waiting victims are woken at once via their `Condition`; all waits are timed (50 ms), so no wakeup can be lost.

### Benchmark Comparison (`5M` tuples, `10` writers + Reader, `100` q/task, `write = 10 ms`)

| Variant | Total (ms) | Writers (ms) | Reader Runs | Reader Avg (ms) | Dirty | Non-Rep | Aborts | Max Abr/Tx | Fin |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `SERIAL` (Task 1) | 10,594 | 10,516 | 2 | 5,283.5 | 0 | 0 | 0 | 0 | 10/10 |
| `REPEATABLE_READ` (Task 1) | 15,076 | – | 0 | – | 0 | 0 | – | – | 0/10 (DL) |
| **`WOUND_WAIT_OLD`** | 2,418 | **1,621** | 2 | 1,199.0 | 0 | 0 | 24 | 4 | 10/10 |
| **`WOUND_WAIT_YOUNG`** | 1,532 | **1,050** | 1 | 1,522.0 | 0 | 0 | 1 | 1 | 10/10 |

Both variants have **0 dirty reads, 0 non-repeatable reads, 0 deadlocks, 0 leaked locks**, and writers finish **6.5×–10× faster than `SERIAL`**. Favor old aborts more here (24 vs. 1). A likely reason: in favor old the Reader gets a fresh, young timestamp after each committed scan, so older writers that need a tuple in its scanned range wound it.

**High contention (`2,000` tuples, `10` writers + Reader, `80` q/task, `write = 5 ms`):**

| Variant | Writers (ms) | Reader Runs | Aborts | Max Abr/Tx | Fin |
|---|---:|---:|---:|---:|---:|
| `WOUND_WAIT_OLD` | 3,090 | 2 | 70 | 18 | 10/10 |
| `WOUND_WAIT_YOUNG` | 2,747 | 12 | 46 | 15 | 10/10 |

---

## Task 3: Atomic Lock-Acquisition Phase (Conservative 2PL)

Each Writer tries to acquire **all** `ids_to_update` write locks up front (`LockManager.tryAcquireAllWriteLocks`) without blocking. On the first conflict it releases **all** locks acquired so far, sleeps according to `WaitStrategy`, and retries. The whole attempt runs inside one critical section of the lock-manager mutex, so no other transaction ever sees a half-acquired lock set. Once all locks are held, the writer performs its updates with zero conflicts and commits. A writer never waits while holding a lock, so no deadlock can form.

**Starvation fix:** under `REPEATABLE_READ` the Reader re-runs back to back and almost always holds read locks on most of the table, so an atomic writer (which needs all its tuples free at the same moment) could fail forever. After `ATOMIC_STARVATION_THRESHOLD = 10` failed attempts a writer marks itself *starving*; the Reader does not start its next scan until no writer is starving. Covered by the regression test "Atomic writers do not starve behind the Reader" (before the fix only 8–9 of 10 writers finished within the timeout in the head-to-head workload; now 10/10).

### 3a) Waiting Strategies (`2,000` tuples, `10` writers, `80` q/task, `write = 5 ms`, no Reader)

| `WaitStrategy` | Writers (ms) | Failed attempts | Status |
|---|---:|---:|---|
| `FIXED_SHORT` (5 ms) | **3,799** | 3,173 | 10/10 OK |
| `RANDOM_UNIFORM` ([1, 20] ms) | 3,823 | 1,525 | 10/10 OK |
| `FIXED_LONG` (25 ms) | 3,862 | 663 | 10/10 OK |
| `EXPONENTIAL_JITTER` (2 ms → 100 ms) | 3,908 | 365 | 10/10 OK |
| `LINEAR_BACKOFF` (`attempt * 2` ms → 100 ms) | 4,213 | 365 | 10/10 OK |

The strategy has **little impact on finish time** (3.8–4.2 s, within ~11 %): with 80 of 2,000 tuples per writer, two writers share at least one tuple most of the time, so the run is close to serial and dominated by write work (`10 × 80 × 5 ms = 4,000 ms`). The strategies mainly change the number of failed attempts (3,173 for fixed-short vs. 365 for the backoff strategies), i.e. CPU wasted on retries. Linear backoff is slowest because after many failures writers sleep longer than necessary.

### 3b) Task 2 vs. Task 3 Across `numQueriesPerTask` (`2,000` tuples, `10` writers, `write = 3 ms`, no Reader)

| `numQueriesPerTask` | `WOUND_WAIT_OLD` (ms / aborts) | `WOUND_WAIT_YOUNG` (ms / aborts) | `ATOMIC_ACQUIRE` (ms / aborts) |
|---:|---:|---:|---:|
| 25 | **203** / 5 | 243 / 6 | 389 / 0 |
| 50 | 893 / 22 | **782** / 19 | 1,009 / 0 |
| 100 | **2,880** / 47 | 3,051 / 53 | 3,389 / 0 |
| 200 | **6,354** / 87 | 6,363 / 85 | 6,488 / 0 |

- **Task 2 is always a bit faster than Task 3**, most clearly at small `q` (`203 ms` vs. `389 ms` at `q = 25`): with timestamps a writer starts updating right away and only waits for the tuple it actually conflicts on, while an atomic writer waits until the whole conflicting transaction is done, plus its sleep.
- In exchange **Task 3 never aborts and never rolls back** (0 vs. 47–87 aborts at `q = 100–200`).
- The gap shrinks as `q` grows (`6,354` vs. `6,488 ms` at `q = 200`), because with many tuples per writer every protocol becomes nearly serial.
- **With Reader on `5,000,000` tuples** (`10` writers, `100` q/task, `write = 10 ms`): `ATOMIC_ACQUIRE` writers finished in **`2,624 ms`**, 2 Reader runs, 0 dirty, 0 non-repeatable, 0 aborts, 38 failed attempts.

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
   - Built bottom-up: (1) standalone `WaitForGraph` unit tests (empty, self-loop, diamond DAG, 2-cycle, 3-cycle, edge/node removal), (2) victim selection & starvation-protection test, (3) rollback before-image restoration & leak test, (4) deterministic cross-lock 2-writer deadlock tests for all 4 protocols, (5) high-contention concurrent stress tests (`12` writers + `Reader`, `80` q/task on `150` tuples) asserting 0 dirty reads, 0 non-repeatable reads, 0 leaked locks, and empty final WFG, (6) a regression test that atomic writers do not starve behind the Reader. All **15/15 tests pass**.

### Benchmark & Head-to-Head Comparison

**Standard `5,000,000` tuples (`10` writers + Reader, `100` q/task, `write = 10 ms`):**
- `WAIT_FOR_GRAPH`: writers **`3,523 ms`** (total `4,218 ms`), `1` Reader run (`4,202 ms`), `0` dirty, `0` non-repeatable, **`21` deadlocks detected and resolved** (`21` aborts, `max = 3`/tx), `10/10 OK`.

**High-contention head-to-head (`2,000` tuples, `10` writers + Reader, `100` q/task, `write = 5 ms`):**

| Protocol | Writers (ms) | Reader Runs | Reader Avg (ms) | Dirty | Non-Rep | Aborts | Max Abr/Tx | Fin | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `SERIAL` | 5,236 | 28 | 187.4 | 0 | 0 | 0 | 0 | 10/10 | OK |
| `WOUND_WAIT_OLD` | **4,564** | 3 | 1,521.0 | 0 | 0 | 95 | 18 | 10/10 | OK |
| `WOUND_WAIT_YOUNG` | 4,802 | 4 | 1,200.3 | 0 | 0 | 80 | 21 | 10/10 | OK |
| `ATOMIC_ACQUIRE` (Exp.) | 5,310 | 19 | 279.5 | 0 | 0 | 0 | 0 | 10/10 | OK |
| `WAIT_FOR_GRAPH` | 6,390 | 3 | 2,130.0 | 0 | 0 | 70 | 15 | 10/10 | OK |

### Key Takeaways
- **All protocols are correct:** 0 dirty reads, 0 non-repeatable reads, 0 leaked locks, all writers commit.
- **Under heavy contention every protocol ends up close to serial** (4.6–6.4 s vs. 5.2 s for `SERIAL`). `WOUND_WAIT_OLD` was fastest here.
- **`WAIT_FOR_GRAPH` aborts less than the timestamp protocols** (70 vs. 80–95), because it only aborts on real cycles instead of on every timestamp conflict, but it was the slowest in this workload: transactions wait in a real cycle until it is detected, and victims back off with exponential jitter (up to 80 ms) before retrying.
- **On 5M tuples (few conflicts)** the graph resolves 21 deadlocks and finishes writers in 3.5 s, about 3× faster than `SERIAL`, but slower than the timestamp protocols (1.0–1.6 s).
- **`ATOMIC_ACQUIRE` never aborts** and, thanks to the starvation fix, now finishes 10/10 with the Reader; it lets the Reader run most often (19 runs) of all non-serial protocols.
- **Next (HW5):** the lock-manager mutex is created fair (`ReentrantLock(true)`), which is slow under contention; a striped or non-fair lock table is the obvious optimization.

package adb_homework_4;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Centralized Lock Manager for Tasks 2, 3, and 4.
 *
 * Design notes:
 *  - A single ReentrantLock ({@link #mutex}) serializes lock-table metadata updates,
 *    making conflict checks, timestamp comparisons, wait-for graph updates, and
 *    condition wakeups strictly atomic (no lost wakeups, no TOCTOU races).
 *  - Per-tuple {@link LockEntry} objects exist ONLY while a writer (or general reader)
 *    holds or waits on that tuple, keeping memory tiny even with 5,000,000 tuples.
 *  - The single sequential {@link Reader} uses an O(1) interval representation
 *    {@code [rangeStart, rangeEnd)} for its REPEATABLE_READ scan locks, avoiding
 *    allocating 5,000,000 LockEntry objects.
 *  - Aborts are cooperative: setting {@code victim.requestAbort()} and signaling its
 *    Condition wakes it immediately; only the owning thread restores before-images
 *    and releases its own locks.
 */
public class LockManager {

    /** Number of aborts after which a transaction is starvation-protected in Task 4. */
    public static final int STARVATION_THRESHOLD = 3;

    /**
     * Task 3: number of failed atomic acquisition attempts after which a writer counts as
     * "starving". While at least one writer starves, the Reader does not start its next
     * full-table transaction, so the starving writer finds the table free of read locks.
     * Without this, an REPEATABLE_READ Reader that re-runs back-to-back holds read locks on
     * (almost) the whole table all the time and atomic writers can starve forever.
     */
    public static final int ATOMIC_STARVATION_THRESHOLD = 10;

    /** Task 3: writers currently flagged as starving (see {@link #ATOMIC_STARVATION_THRESHOLD}). */
    private final java.util.concurrent.atomic.AtomicInteger starvingWriters =
            new java.util.concurrent.atomic.AtomicInteger(0);

    private final LockProtocol protocol;
    private final ReentrantLock mutex = new ReentrantLock(true);

    /** Sparse map of tupleId -> lock state (only tuples currently locked/waited by writers or general readers). */
    private final Map<Integer, LockEntry> entries = new HashMap<>();

    /** Fast-path O(1) interval tracking for the single sequential full-table Reader. */
    private Transaction rangeReader = null;
    private int rangeStart = 0; // inclusive (already released in Pass 2)
    private int rangeEnd = 0;   // exclusive (already acquired in Pass 1)

    /** Wait-For Graph used in Task 4 (WAIT_FOR_GRAPH). */
    private final WaitForGraph wfg = new WaitForGraph();

    // ---- Telemetry ----
    private final AtomicLong woundsIssued = new AtomicLong(0);
    private final AtomicLong deadlocksDetected = new AtomicLong(0);
    private final AtomicLong atomicFailures = new AtomicLong(0);
    private final AtomicLong waitEvents = new AtomicLong(0);
    private final AtomicLong abortedTransactions = new AtomicLong(0);
    private final AtomicLong maxAbortsPerTx = new AtomicLong(0);

    public LockManager(LockProtocol protocol) {
        this.protocol = protocol;
    }

    public LockProtocol getProtocol() {
        return protocol;
    }

    public long getWoundsIssued() { return woundsIssued.get(); }
    public long getDeadlocksDetected() { return deadlocksDetected.get(); }
    public long getAtomicFailures() { return atomicFailures.get(); }
    public long getWaitEvents() { return waitEvents.get(); }
    public long getAbortedTransactions() { return abortedTransactions.get(); }
    public long getMaxAbortsPerTx() { return maxAbortsPerTx.get(); }

    /** Task 3: a writer reached the starvation threshold (call once per writer). */
    public void markWriterStarving() {
        starvingWriters.incrementAndGet();
    }

    /** Task 3: a writer flagged as starving finally acquired its locks (or gave up). */
    public void unmarkWriterStarving() {
        starvingWriters.decrementAndGet();
    }

    /** Task 3: true while at least one atomic writer is starving; the Reader then yields. */
    public boolean hasStarvingWriters() {
        return starvingWriters.get() > 0;
    }

    public void recordAbort(Transaction tx) {
        long count = tx.incrementAbortCount();
        abortedTransactions.incrementAndGet();
        maxAbortsPerTx.accumulateAndGet(count, Math::max);
    }

    public void resetMetrics() {
        woundsIssued.set(0);
        deadlocksDetected.set(0);
        atomicFailures.set(0);
        waitEvents.set(0);
        abortedTransactions.set(0);
        maxAbortsPerTx.set(0);
    }

    /** Returns total number of active lock entries + range reader active flag (should be 0 after completion). */
    public int getActiveLockCount() {
        mutex.lock();
        try {
            int count = entries.size();
            if (rangeReader != null && rangeStart < rangeEnd) {
                count += (rangeEnd - rangeStart);
            }
            return count;
        } finally {
            mutex.unlock();
        }
    }

    public int getWfgNodeCount() {
        mutex.lock();
        try {
            return wfg.nodeCount();
        } finally {
            mutex.unlock();
        }
    }

    public int getWfgEdgeCount() {
        mutex.lock();
        try {
            return wfg.edgeCount();
        } finally {
            mutex.unlock();
        }
    }

    // ------------------------------------------------------------------
    // Write Lock Acquisition (Writers)
    // ------------------------------------------------------------------

    /**
     * Acquire an exclusive write lock on {@code tid} under the active protocol
     * (WOUND_WAIT_OLD, WOUND_WAIT_YOUNG, or WAIT_FOR_GRAPH).
     *
     * @throws AbortException if this transaction is aborted before acquiring the lock.
     */
    public void acquireWriteLock(final int tid, final Transaction tx) {
        mutex.lock();
        try {
            while (true) {
                checkAbortedLocked(tx);

                LockEntry entry = entries.get(tid);
                List<Transaction> conflicts = collectWriteConflictsLocked(tid, tx, entry);

                if (conflicts.isEmpty()) {
                    entry = getOrCreateEntry(tid);
                    entry.writer = tx;
                    tx.writeLockGranted(tid);
                    if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                        wfg.clearOutgoingEdges(tx.getTxId());
                        wfg.addNode(tx);
                    }
                    tx.waitingCondition = null;
                    return;
                }

                // Conflict exists -> apply protocol
                handleConflictLocked(tid, tx, getOrCreateEntry(tid), conflicts);
            }
        } finally {
            mutex.unlock();
        }
    }

    /**
     * Task 3: Atomic lock-acquisition phase (Conservative 2PL with try-lock & release-all).
     * Acquires locks for all {@code tids} in the given order without blocking.
     * If ANY tuple conflicts, immediately releases ALL locks acquired so far and returns {@code false}.
     *
     * @return true if ALL write locks were acquired, false if a conflict occurred (and all locks were released).
     */
    public boolean tryAcquireAllWriteLocks(final int[] tids, final Transaction tx) {
        mutex.lock();
        try {
            int acquired = 0;
            for (int i = 0; i < tids.length; i++) {
                int tid = tids[i];
                LockEntry entry = entries.get(tid);
                List<Transaction> conflicts = collectWriteConflictsLocked(tid, tx, entry);
                if (!conflicts.isEmpty()) {
                    // Release all locks acquired so far in this attempt (reverse order)
                    for (int j = acquired - 1; j >= 0; j--) {
                        releaseWriteLockLocked(tids[j], tx);
                    }
                    tx.clearRecordedWriteLocks();
                    atomicFailures.incrementAndGet();
                    return false;
                }
                entry = getOrCreateEntry(tid);
                entry.writer = tx;
                tx.writeLockGranted(tid);
                acquired++;
            }
            return true;
        } finally {
            mutex.unlock();
        }
    }

    /** Release a single write lock held by {@code tx}. */
    public void releaseWriteLock(final int tid, final Transaction tx) {
        mutex.lock();
        try {
            releaseWriteLockLocked(tid, tx);
        } finally {
            mutex.unlock();
        }
    }

    /** Release all write locks held by {@code tx} (commit or rollback) and remove from WFG. */
    public void releaseAllWriteLocks(final List<Integer> tids, final Transaction tx) {
        mutex.lock();
        try {
            for (int i = tids.size() - 1; i >= 0; i--) {
                releaseWriteLockLocked(tids.get(i), tx);
            }
            if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                wfg.removeNode(tx.getTxId());
            }
        } finally {
            mutex.unlock();
        }
    }

    /**
     * Atomically check that {@code tx} has NOT been aborted, run {@code onCommit} (which sets
     * {@code committed = true} before any lock becomes visible to others), and release all
     * write locks. Eliminates the classic commit-vs-wound race condition.
     *
     * @return true if committed cleanly; false if {@code tx} was aborted and must roll back.
     */
    public boolean tryCommitWriteLocks(final List<Integer> tids, final Transaction tx, final Runnable onCommit) {
        mutex.lock();
        try {
            if (tx.isAbortRequested()) {
                if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                    wfg.clearOutgoingEdges(tx.getTxId());
                }
                return false;
            }
            onCommit.run();
            for (int i = tids.size() - 1; i >= 0; i--) {
                releaseWriteLockLocked(tids.get(i), tx);
            }
            if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                wfg.removeNode(tx.getTxId());
            }
            return true;
        } finally {
            mutex.unlock();
        }
    }

    private void releaseWriteLockLocked(final int tid, final Transaction tx) {
        LockEntry entry = entries.get(tid);
        if (entry != null && entry.writer == tx) {
            entry.writer = null;
            entry.cond.signalAll();
            cleanupEntryIfEmpty(tid, entry);
        }
    }

    // ------------------------------------------------------------------
    // Read Lock Acquisition - Fast-Path for Single Sequential Reader
    // ------------------------------------------------------------------

    /**
     * Acquire the next sequential read lock {@code tid} for the single full-table Reader
     * (must be called with tid = 0, 1, ..., numTuples - 1 during Pass 1).
     */
    public void acquireSequentialReadLock(final int tid, final Transaction reader) {
        mutex.lock();
        try {
            if (rangeReader == null) {
                rangeReader = reader;
                rangeStart = 0;
                rangeEnd = 0;
            }
            while (true) {
                checkAbortedLocked(reader);

                LockEntry entry = entries.get(tid);
                if (entry == null || entry.writer == null || entry.writer == reader) {
                    rangeEnd = tid + 1;
                    reader.setRecordedReadCount(rangeEnd - rangeStart);
                    if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                        wfg.clearOutgoingEdges(reader.getTxId());
                        wfg.addNode(reader);
                    }
                    reader.waitingCondition = null;
                    return;
                }

                // Conflict with entry.writer
                List<Transaction> conflicts = new ArrayList<>(1);
                conflicts.add(entry.writer);
                handleConflictLocked(tid, reader, entry, conflicts);
            }
        } finally {
            mutex.unlock();
        }
    }

    /**
     * Release the next sequential read lock {@code tid} held by the single full-table Reader
     * (must be called with tid = 0, 1, ..., numTuples - 1 during Pass 2).
     */
    public void releaseSequentialReadLock(final int tid, final Transaction reader) {
        mutex.lock();
        try {
            if (rangeReader == reader) {
                rangeStart = tid + 1;
                reader.setRecordedReadCount(Math.max(0, rangeEnd - rangeStart));
                LockEntry entry = entries.get(tid);
                if (entry != null) {
                    entry.cond.signalAll();
                    cleanupEntryIfEmpty(tid, entry);
                }
                if (rangeStart >= rangeEnd) {
                    rangeReader = null;
                    rangeStart = 0;
                    rangeEnd = 0;
                    if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                        wfg.removeNode(reader.getTxId());
                    }
                }
            }
        } finally {
            mutex.unlock();
        }
    }

    /**
     * Release ALL sequential read locks held by the single full-table Reader (used on abort/rollback).
     */
    public void releaseAllSequentialReadLocks(final Transaction reader) {
        mutex.lock();
        try {
            if (rangeReader == reader) {
                int s = rangeStart;
                int e = rangeEnd;
                rangeReader = null;
                rangeStart = 0;
                rangeEnd = 0;
                reader.setRecordedReadCount(0);
                // Signal any writers waiting on tuples in the released range
                for (Map.Entry<Integer, LockEntry> me : entries.entrySet()) {
                    int tid = me.getKey();
                    if (tid >= s && tid < e) {
                        me.getValue().cond.signalAll();
                    }
                }
                if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                    wfg.removeNode(reader.getTxId());
                }
            }
        } finally {
            mutex.unlock();
        }
    }

    // ------------------------------------------------------------------
    // Read Lock Acquisition - General Multi-Reader (arbitrary tids)
    // ------------------------------------------------------------------

    /** General read lock acquisition for arbitrary tuple IDs and multiple concurrent readers. */
    public void acquireReadLock(final int tid, final Transaction tx) {
        mutex.lock();
        try {
            while (true) {
                checkAbortedLocked(tx);

                LockEntry entry = entries.get(tid);
                if (entry == null || entry.writer == null || entry.writer == tx) {
                    entry = getOrCreateEntry(tid);
                    entry.readers.add(tx);
                    tx.readLockGranted(tid);
                    if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                        wfg.clearOutgoingEdges(tx.getTxId());
                        wfg.addNode(tx);
                    }
                    tx.waitingCondition = null;
                    return;
                }

                List<Transaction> conflicts = new ArrayList<>(1);
                conflicts.add(entry.writer);
                handleConflictLocked(tid, tx, entry, conflicts);
            }
        } finally {
            mutex.unlock();
        }
    }

    public void releaseReadLock(final int tid, final Transaction tx) {
        mutex.lock();
        try {
            releaseReadLockLocked(tid, tx);
        } finally {
            mutex.unlock();
        }
    }

    public void releaseAllReadLocks(final List<Integer> tids, final Transaction tx) {
        mutex.lock();
        try {
            for (int i = tids.size() - 1; i >= 0; i--) {
                releaseReadLockLocked(tids.get(i), tx);
            }
            if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                wfg.removeNode(tx.getTxId());
            }
        } finally {
            mutex.unlock();
        }
    }

    private void releaseReadLockLocked(final int tid, final Transaction tx) {
        LockEntry entry = entries.get(tid);
        if (entry != null && entry.readers.remove(tx)) {
            entry.cond.signalAll();
            cleanupEntryIfEmpty(tid, entry);
        }
    }

    /** Called when a transaction commits (even if it held 0 locks) to clean up its WFG node. */
    public void finishTransaction(final Transaction tx) {
        if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
            mutex.lock();
            try {
                wfg.removeNode(tx.getTxId());
            } finally {
                mutex.unlock();
            }
        }
    }

    // ------------------------------------------------------------------
    // Conflict Resolution Logic (Tasks 2 & 4)
    // ------------------------------------------------------------------

    private List<Transaction> collectWriteConflictsLocked(final int tid, final Transaction tx, final LockEntry entry) {
        List<Transaction> conflicts = null;
        if (entry != null) {
            if (entry.writer != null && entry.writer != tx) {
                conflicts = new ArrayList<>(2);
                conflicts.add(entry.writer);
            }
            if (!entry.readers.isEmpty()) {
                for (Transaction r : entry.readers) {
                    if (r != tx) {
                        if (conflicts == null) conflicts = new ArrayList<>(2);
                        conflicts.add(r);
                    }
                }
            }
        }
        if (rangeReader != null && rangeReader != tx && tid >= rangeStart && tid < rangeEnd) {
            if (conflicts == null) conflicts = new ArrayList<>(1);
            conflicts.add(rangeReader);
        }
        return conflicts == null ? java.util.Collections.emptyList() : conflicts;
    }

    private void handleConflictLocked(final int tid, final Transaction requester,
                                      final LockEntry entry, final List<Transaction> conflicts) {
        if (protocol == LockProtocol.WOUND_WAIT_OLD) {
            // Favor OLD: smaller timestamp wins and immediately aborts younger holder(s).
            long reqTs = requester.getTimestamp();
            for (Transaction holder : conflicts) {
                if (reqTs < holder.getTimestamp() && !holder.isAbortRequested()) {
                    if (holder.requestAbort()) {
                        woundsIssued.incrementAndGet();
                        wakeTransactionLocked(holder);
                    }
                }
            }
            waitOnEntryLocked(requester, entry);
        } else if (protocol == LockProtocol.WOUND_WAIT_YOUNG) {
            // Favor YOUNG: larger timestamp wins and immediately aborts older holder(s).
            long reqTs = requester.getTimestamp();
            for (Transaction holder : conflicts) {
                if (reqTs > holder.getTimestamp() && !holder.isAbortRequested()) {
                    if (holder.requestAbort()) {
                        woundsIssued.incrementAndGet();
                        wakeTransactionLocked(holder);
                    }
                }
            }
            waitOnEntryLocked(requester, entry);
        } else if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
            // Update WFG outgoing edges for requester
            wfg.clearOutgoingEdges(requester.getTxId());
            wfg.addNode(requester);
            for (Transaction holder : conflicts) {
                // Skip holders already marked for abort (they are unwinding unconditionally)
                if (!holder.isAbortRequested()) {
                    wfg.addEdge(requester, holder);
                }
            }

            // Event-driven incremental cycle detection starting from requester
            List<Transaction> cycle = wfg.findCycleFrom(requester.getTxId());
            while (!cycle.isEmpty()) {
                Transaction victim = selectVictim(cycle);
                deadlocksDetected.incrementAndGet();
                wfg.clearOutgoingEdges(victim.getTxId());
                victim.requestAbort();
                wakeTransactionLocked(victim);
                if (victim == requester) {
                    requester.waitingCondition = null;
                    throw new AbortException("WFG deadlock victim (tx " + requester.getTxId() + ")");
                }
                cycle = wfg.findCycleFrom(requester.getTxId());
            }
            waitOnEntryLocked(requester, entry);
        } else {
            // ATOMIC_ACQUIRE never blocks here, but guard cleanly just in case.
            waitOnEntryLocked(requester, entry);
        }
    }

    /**
     * Decision component for Task 4 victim selection:
     *  1. Exclude starvation-protected transactions (abortCount >= STARVATION_THRESHOLD)
     *     whenever another candidate exists.
     *  2. Protect the oldest active transaction in the cycle whenever >= 2 eligible exist
     *     (guarantees bounded aborts & no starvation).
     *  3. Among remaining candidates, pick the lowest rollback cost (fewest modified tuples),
     *     breaking ties by youngest timestamp (highest timestamp value).
     */
    Transaction selectVictim(List<Transaction> cycle) {
        List<Transaction> eligible = new ArrayList<>();
        for (Transaction tx : cycle) {
            if (tx.getAbortCount() < STARVATION_THRESHOLD) {
                eligible.add(tx);
            }
        }
        if (eligible.isEmpty()) {
            eligible = cycle;
        }

        // Protect oldest transaction in the cycle if at least one other candidate exists
        if (eligible.size() > 1) {
            Transaction oldest = eligible.get(0);
            for (Transaction tx : eligible) {
                if (tx.getTimestamp() < oldest.getTimestamp()) {
                    oldest = tx;
                }
            }
            List<Transaction> nonOldest = new ArrayList<>(eligible.size() - 1);
            for (Transaction tx : eligible) {
                if (tx != oldest) {
                    nonOldest.add(tx);
                }
            }
            eligible = nonOldest;
        }

        Transaction best = eligible.get(0);
        int bestCost = rollbackCost(best);
        for (int i = 1; i < eligible.size(); i++) {
            Transaction cand = eligible.get(i);
            int cost = rollbackCost(cand);
            if (cost < bestCost || (cost == bestCost && cand.getTimestamp() > best.getTimestamp())) {
                best = cand;
                bestCost = cost;
            }
        }
        return best;
    }

    private int rollbackCost(Transaction tx) {
        if (tx.isReader()) {
            // Reader has no dirty writes to undo, but gets more expensive the further it has scanned.
            return 1 + (tx.getHeldReadCount() / 250_000);
        }
        // Writers must restore before-images for every held write lock.
        return tx.getHeldWriteCount() * 10;
    }

    private void waitOnEntryLocked(final Transaction tx, final LockEntry entry) {
        waitEvents.incrementAndGet();
        tx.waitingCondition = entry.cond;
        try {
            entry.cond.await(50, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            // Check abort flag below; do not lose interrupt status if not aborted
            if (!tx.isAbortRequested()) {
                Thread.currentThread().interrupt();
            }
        } finally {
            tx.waitingCondition = null;
        }
        checkAbortedLocked(tx);
    }

    private void checkAbortedLocked(final Transaction tx) {
        if (tx.isAbortRequested()) {
            if (protocol == LockProtocol.WAIT_FOR_GRAPH) {
                wfg.clearOutgoingEdges(tx.getTxId());
            }
            tx.waitingCondition = null;
            throw new AbortException("Transaction " + tx.getTxId() + " aborted");
        }
    }

    private void wakeTransactionLocked(final Transaction tx) {
        Condition c = tx.waitingCondition;
        if (c != null) {
            c.signalAll();
        }
    }

    private LockEntry getOrCreateEntry(final int tid) {
        LockEntry e = entries.get(tid);
        if (e == null) {
            e = new LockEntry(mutex.newCondition());
            entries.put(tid, e);
        }
        return e;
    }

    private void cleanupEntryIfEmpty(final int tid, final LockEntry entry) {
        if (entry.writer == null && entry.readers.isEmpty() && !mutex.hasWaiters(entry.cond)) {
            entries.remove(tid);
        }
    }

    /** Per-tuple lock state stored inside {@link #entries}. */
    private static final class LockEntry {
        Transaction writer = null;
        final Set<Transaction> readers = new HashSet<>(2);
        final Condition cond;

        LockEntry(Condition cond) {
            this.cond = cond;
        }
    }
}

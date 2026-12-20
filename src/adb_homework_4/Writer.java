package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Writer transaction updating {@code numQueriesPerTask} distinct random tuples.
 * Supports:
 *  - Task 1: Original Semaphore-based isolation levels (READ_UN_COMMITED, READ_COMMITED, REPEATABLE_READ, SERIAL)
 *  - Task 2: Timestamp-based deadlock avoidance (WOUND_WAIT_OLD, WOUND_WAIT_YOUNG)
 *  - Task 3: Atomic lock-acquisition phase (ATOMIC_ACQUIRE) with configurable WaitStrategy
 *  - Task 4: Wait-For Graph deadlock resolution (WAIT_FOR_GRAPH)
 *
 * Original author: Martin Schaeler (martin.schaeler@kit.edu)
 * Extended for Winter 2026 Homework 4.
 */
public class Writer extends Transaction {
    final int task;
    /**
     * IDs of tuples to update:
     *  (1) NOT ordered (preserves realistic deadlock potential).
     *  (2) No duplicates (never double-locks the same tuple).
     */
    final int[] ids_to_update;
    /** Indicates whether this transaction's updates have committed (checked by Reader). */
    final public AtomicBoolean comitted = new AtomicBoolean(false);
    final LockingTable table;
    /** Before-images corresponding index-for-index to {@link #myWriteLocks}. */
    final ArrayList<double[]> beforeImages = new ArrayList<double[]>();

    /** Total number of attempts (1 = succeeded without abort). */
    public volatile int attempts = 0;

    /** Track tuple IDs that were updated (so rollback restores exact before-images). */
    final ArrayList<Integer> updatedTids = new ArrayList<Integer>();

    public Writer(int id, LockingTable t) {
        this.task = id;
        this.table = t;
        this.ids_to_update = new int[LockingTable.numQueriesPerTask];
        Arrays.fill(this.ids_to_update, -1); // allow tuple ID 0 to be selected
        getTuplesForUpdate();
    }

    private void getTuplesForUpdate() {
        for (int q = 0; q < ids_to_update.length; q++) {
            int id;
            while (contains((id = table.rand.nextInt(table.numTuples)), this.ids_to_update)) {
                // re-draw duplicate
            }
            ids_to_update[q] = id;
        }
    }

    private boolean contains(int id, int[] array) {
        for (int v : array) {
            if (v == id) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void run() {
        ownerThread = Thread.currentThread();

        if (table.protocol == LockProtocol.STANDARD_2PL) {
            runStandard2PL();
        } else if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
            runTableLocked();
        } else if (table.isolationLevel == LockingTable.READ_UN_COMMITED) {
            runUncommitted();
        } else if (table.protocol == LockProtocol.ATOMIC_ACQUIRE) {
            runAtomicAcquire();
        } else {
            // Task 2 (WOUND_WAIT_OLD / WOUND_WAIT_YOUNG) and Task 4 (WAIT_FOR_GRAPH)
            runLockManager2PL();
        }

        if (!table.stopRequested.get()) {
            int finisher = table.tasksFinished.incrementAndGet();
            if (finisher == LockingTable.numTasks && table.startTimeMs > 0) {
                table.writerElapsedMs = System.currentTimeMillis() - table.startTimeMs;
            }
            if (table.verbose) {
                System.out.println("Done task " + task
                        + (attempts > 1 ? " (attempts=" + attempts + ", aborts=" + getAbortCount() + ")" : "")
                        + ". I am finisher number " + finisher);
            }
        }
    }

    // ------------------------------------------------------------------
    // Task 1: Original Semaphore-based isolation levels
    // ------------------------------------------------------------------

    private void runStandard2PL() {
        try {
            if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
                runTableLocked();
            } else if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
                update_repeatable_read();
            } else if (table.isolationLevel == LockingTable.READ_COMMITED) {
                update_read_commited();
            } else if (table.isolationLevel == LockingTable.READ_UN_COMMITED) {
                runUncommitted();
            } else {
                System.err.println("ISOLATION_LEVEL=" + table.isolationLevel + " currently not supported.");
            }
        } catch (AbortException e) {
            // Triggered only on Task 1 timeout stop
            rollback();
        }
    }

    private void runTableLocked() {
        table.getTableLock();
        try {
            update();
            comitted.set(true); // before releasing table lock
        } finally {
            table.releaseTableLock();
        }
    }

    private void runUncommitted() {
        update();
        comitted.set(true);
    }

    void update_repeatable_read() {
        begin_of_transaction();
        for (int tid : ids_to_update) {
            table.getWriteLock(tid, this);
            double new_value = table.randomValue();
            double[] before = table.update(tid, task, new_value);
            beforeImages.add(before);
            updatedTids.add(tid);
        }
        comitted.set(true); // must be set before releasing locks
        for (int tid : ids_to_update) {
            table.releaseWriteLock(tid);
        }
        clearRecordedWriteLocks();
        beforeImages.clear();
        updatedTids.clear();
    }

    void update_read_commited() {
        // Note: write locks MUST be held until commit even in READ COMMITTED
        // to prevent dirty reads and cascading aborts.
        update_repeatable_read();
    }

    // ------------------------------------------------------------------
    // Tasks 2 & 4: Timestamp avoidance (Wound-Wait / Favor-Young) & WFG
    // ------------------------------------------------------------------

    private void runLockManager2PL() {
        LockManager lm = table.lockManager;
        ensureTimestamp(); // keep original timestamp across restarts

        while (true) {
            if (table.stopRequested.get()) {
                return;
            }
            attempts++;
            begin_of_transaction();
            beforeImages.clear();
            updatedTids.clear();
            comitted.set(false);

            try {
                for (int tid : ids_to_update) {
                    if (table.stopRequested.get()) {
                        throw new AbortException("Stopped due to timeout");
                    }
                    lm.acquireWriteLock(tid, this);
                    if (isAbortRequested()) {
                        throw new AbortException("Aborted before update");
                    }
                    double new_value = table.randomValue();
                    double[] before = table.update(tid, task, new_value);
                    beforeImages.add(before);
                    updatedTids.add(tid);
                    if (isAbortRequested() || table.stopRequested.get()) {
                        throw new AbortException("Aborted during/after update");
                    }
                }

                // Atomic commit-check + release prevents commit-vs-wound race
                boolean ok = lm.tryCommitWriteLocks(myWriteLocks, this, () -> comitted.set(true));
                if (!ok) {
                    throw new AbortException("Aborted right before commit");
                }
                clearRecordedWriteLocks();
                beforeImages.clear();
                updatedTids.clear();
                return;
            } catch (AbortException e) {
                rollback();
                if (table.stopRequested.get()) {
                    return;
                }
                lm.recordAbort(this);
                if (table.verbose) {
                    System.err.println("Task " + task + " (ts=" + getTimestamp()
                            + ") ABORTED on attempt " + attempts + ": " + e.getMessage() + " -> retrying");
                }
                // Exponential backoff with jitter prevents thrashing under extreme contention
                long cap = (table.protocol == LockProtocol.WAIT_FOR_GRAPH)
                        ? Math.min(80L, 2L << Math.min(getAbortCount(), 6))
                        : 5L;
                sleepQuietly(ThreadLocalRandom.current().nextLong(1L, cap + 1L));
            }
        }
    }

    // ------------------------------------------------------------------
    // Task 3: Atomic Lock-Acquisition Phase (Conservative 2PL)
    // ------------------------------------------------------------------

    /** true while this writer is registered as starving in the LockManager (Task 3). */
    private boolean starvingFlag = false;

    private void runAtomicAcquire() {
        try {
            atomicAcquireLoop(table.lockManager, table.waitStrategy);
        } finally {
            unmarkStarving(table.lockManager); // also on timeout/stop
        }
    }

    private void unmarkStarving(LockManager lm) {
        if (starvingFlag) {
            lm.unmarkWriterStarving();
            starvingFlag = false;
        }
    }

    private void atomicAcquireLoop(LockManager lm, WaitStrategy strategy) {
        int failCount = 0;
        while (true) {
            if (table.stopRequested.get()) {
                return;
            }
            attempts++;
            begin_of_transaction();
            beforeImages.clear();
            updatedTids.clear();
            comitted.set(false);

            // Phase 1: Acquire ALL write locks up front (release all immediately on any conflict)
            boolean gotAll = lm.tryAcquireAllWriteLocks(ids_to_update, this);
            if (!gotAll) {
                long sleepMs = strategy.computeSleepMs(failCount++);
                if (!starvingFlag && failCount >= LockManager.ATOMIC_STARVATION_THRESHOLD) {
                    // Starvation avoidance: ask the Reader to pause before its next run.
                    lm.markWriterStarving();
                    starvingFlag = true;
                }
                if (table.verbose && (failCount == 1 || failCount % 50 == 0)) {
                    System.out.println("Task " + task + " atomic lock failed (#" + failCount
                            + "), sleeping " + sleepMs + " ms");
                }
                sleepQuietly(sleepMs);
                continue;
            }

            // Got all locks: the Reader may start its next scan again (it will wait for our locks).
            unmarkStarving(lm);

            // Phase 2: All locks are held -> no conflicts or deadlocks possible! Perform all updates.
            for (int tid : ids_to_update) {
                double new_value = table.randomValue();
                double[] before = table.update(tid, task, new_value);
                beforeImages.add(before);
                updatedTids.add(tid);
            }

            // Phase 3: Commit and release all locks
            comitted.set(true);
            lm.releaseAllWriteLocks(myWriteLocks, this);
            clearRecordedWriteLocks();
            beforeImages.clear();
            updatedTids.clear();
            return;
        }
    }

    private void update() {
        for (int tid : ids_to_update) {
            double new_value = table.randomValue();
            double[] before = table.update(tid, task, new_value);
            beforeImages.add(before);
            updatedTids.add(tid);
        }
    }

    private static void sleepQuietly(long ms) {
        if (ms <= 0) return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public String toString() {
        return "Task " + task + " updating "
                + ((ids_to_update.length < 10)
                    ? Arrays.toString(ids_to_update)
                    : "[" + ids_to_update[0] + ", " + ids_to_update[1] + ", " + ids_to_update[2] + ", ...]");
    }

    @Override
    public boolean rollback() {
        // 1. Restore before-images in REVERSE order while still holding all write locks
        for (int i = beforeImages.size() - 1; i >= 0; i--) {
            int tid = updatedTids.get(i);
            double[] beforeImage = beforeImages.get(i);
            table.restoreOldTupleValues(beforeImage, tid);
        }
        beforeImages.clear();
        updatedTids.clear();
        comitted.set(false);

        // 2. Release all held write & read locks
        if (table.lockManager != null) {
            table.lockManager.releaseAllWriteLocks(myWriteLocks, this);
            if (!myReadLocks.isEmpty()) {
                table.lockManager.releaseAllReadLocks(myReadLocks, this);
            }
        } else {
            for (int i = myWriteLocks.size() - 1; i >= 0; i--) {
                table.releaseWriteLock(myWriteLocks.get(i));
            }
            for (int i = myReadLocks.size() - 1; i >= 0; i--) {
                table.releaseReadLock(myReadLocks.get(i));
            }
        }

        clearRecordedWriteLocks();
        clearRecordedReadLocks();
        isRolledBack.set(true);
        // Clear any pending interrupt flag caused by abort wakeup
        Thread.interrupted();
        return true;
    }
}

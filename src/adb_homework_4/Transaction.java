package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;

/**
 * Extends Java's Runnable interface with transaction lifecycle, lock tracking,
 * timestamp metadata, abort signaling, and rollback() for Tasks 1-4.
 *
 * Thread-safety design:
 *  - Only the OWNING transaction thread mutates myReadLocks and myWriteLocks.
 *  - Cross-thread abort requests (Tasks 2 and 4) use cooperative/lazy cancellation
 *    via {@link #abortRequested} (inspired by ToyExample.java) plus waking the
 *    transaction's wait condition so it unwinds immediately.
 *  - {@link #heldWriteCount} and {@link #heldReadCount} are atomic mirrors so the
 *    WFG victim selector can inspect rollback cost safely without racing on lists.
 */
public abstract class Transaction implements Runnable {

    private static final AtomicInteger NEXT_TX_ID = new AtomicInteger(1);
    private static final AtomicLong NEXT_TIMESTAMP = new AtomicLong(1);

    /** Globally unique ID for this transaction instance (used as node key in WaitForGraph). */
    private final int txId = NEXT_TX_ID.getAndIncrement();

    /** Transaction start timestamp (smaller value = older transaction). */
    private volatile long timestamp = 0;

    /** Whether a timestamp has already been assigned (preserved across restarts). */
    private volatile boolean hasTimestamp = false;

    /** Number of times this transaction has been aborted and restarted. */
    final AtomicInteger abortCount = new AtomicInteger(0);

    /** Read locks currently held by this transaction (mutated ONLY by owning thread). */
    ArrayList<Integer> myReadLocks = new ArrayList<Integer>();

    /** Write locks currently held by this transaction (mutated ONLY by owning thread). */
    ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();

    /** Atomic lock counts readable safely from other threads (e.g., WFG victim selection). */
    private final AtomicInteger heldReadCount = new AtomicInteger(0);
    private final AtomicInteger heldWriteCount = new AtomicInteger(0);

    /**
     * true indicates the transaction was rolled back and needs to be started again.
     */
    AtomicBoolean isRolledBack = new AtomicBoolean(false);

    /** Cooperative abort flag set by another transaction (wound-wait / favor-young / WFG). */
    final AtomicBoolean abortRequested = new AtomicBoolean(false);

    /** Condition variable the transaction is currently waiting on (managed by LockManager). */
    volatile Condition waitingCondition = null;

    /** Optional reference to the thread executing this transaction (used for waking sleepers). */
    volatile Thread ownerThread = null;

    public static void resetCounters() {
        NEXT_TX_ID.set(1);
        NEXT_TIMESTAMP.set(1);
    }

    public int getTxId() {
        return txId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    /** Assign a fresh timestamp if none is set yet (preserves original timestamp on restart). */
    public long ensureTimestamp() {
        if (!hasTimestamp) {
            timestamp = NEXT_TIMESTAMP.getAndIncrement();
            hasTimestamp = true;
        }
        return timestamp;
    }

    /** Force-assign a brand-new (younger) timestamp. */
    public long assignNewTimestamp() {
        timestamp = NEXT_TIMESTAMP.getAndIncrement();
        hasTimestamp = true;
        return timestamp;
    }

    public void resetTimestamp() {
        hasTimestamp = false;
        timestamp = 0;
    }

    public int getAbortCount() {
        return abortCount.get();
    }

    public int incrementAbortCount() {
        return abortCount.incrementAndGet();
    }

    public boolean isReader() {
        return false;
    }

    /** Request this transaction to abort cooperatively at the earliest safe point. */
    public boolean requestAbort() {
        return abortRequested.compareAndSet(false, true);
    }

    public boolean isAbortRequested() {
        return abortRequested.get();
    }

    public void clearAbortFlag() {
        abortRequested.set(false);
        isRolledBack.set(false);
    }

    public boolean begin_of_transaction() {
        ownerThread = Thread.currentThread();
        myReadLocks.clear();
        myWriteLocks.clear();
        heldReadCount.set(0);
        heldWriteCount.set(0);
        abortRequested.set(false);
        isRolledBack.set(false);
        ensureTimestamp();
        return true;
    }

    public ArrayList<Integer> myReadLocks() {
        return this.myReadLocks;
    }

    public ArrayList<Integer> myWriteLocks() {
        return this.myWriteLocks;
    }

    public int getHeldReadCount() {
        return heldReadCount.get();
    }

    public int getHeldWriteCount() {
        return heldWriteCount.get();
    }

    public int getHeldLockCount() {
        return heldReadCount.get() + heldWriteCount.get();
    }

    public abstract boolean rollback();

    /**
     * Records that a read lock on tuple {@code id} has been acquired.
     */
    public void readLockGranted(final int id) {
        myReadLocks.add(id);
        heldReadCount.incrementAndGet();
    }

    /**
     * Records that a write lock on tuple {@code id} has been acquired.
     */
    public void writeLockGranted(final int id) {
        myWriteLocks.add(id);
        heldWriteCount.incrementAndGet();
    }

    /**
     * Forget the most recently recorded read lock (it was just released again).
     * Used by READ_COMMITTED scans, which release every read lock right after reading,
     * so the bookkeeping list does not grow to millions of boxed Integers per scan.
     */
    public void readLockReleasedLast() {
        int n = myReadLocks.size();
        if (n > 0) {
            myReadLocks.remove(n - 1);
            heldReadCount.decrementAndGet();
        }
    }

    protected void clearRecordedReadLocks() {
        myReadLocks.clear();
        heldReadCount.set(0);
    }

    protected void clearRecordedWriteLocks() {
        myWriteLocks.clear();
        heldWriteCount.set(0);
    }

    protected void setRecordedReadCount(int count) {
        heldReadCount.set(count);
    }

    public boolean isRolledBack() {
        return this.isRolledBack.get();
    }
}

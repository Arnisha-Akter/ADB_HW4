package adb_homework_4;

import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Simplified single-table database infrastructure supporting:
 *  - Task 1: All four SQL isolation levels via Semaphore-based 2PL / table locks (STANDARD_2PL).
 *  - Task 2: Deadlock avoidance via timestamp protocol (WOUND_WAIT_OLD & WOUND_WAIT_YOUNG).
 *  - Task 3: Atomic lock-acquisition phase (ATOMIC_ACQUIRE) with configurable WaitStrategy.
 *  - Task 4: Deadlock resolution via Wait-For Graph (WAIT_FOR_GRAPH).
 *
 * Original author: Martin Schaeler (martin.schaeler@kit.edu)
 * Extended for Winter 2026 Homework 4.
 */
public class LockingTable {
    /** Number of Writer tasks updating the DB concurrently. */
    static int numTasks = 10;
    /** Number of update statements per task. */
    static int numQueriesPerTask = 100;
    /** Default table size matching starter code. */
    static final int THOUSAND = 1000;
    static final int DEFAULT_NUM_TUPLES = 5 * THOUSAND * THOUSAND;
    /** Parameter scaling the write cost in update() (ms). */
    static long ADDITIONAL_WRITE_COST = 10;

    /** These are the transactions issuing only write locks. */
    final Writer[] myWriter;

    /** Deterministic seed for table generation and writer tuple selection. */
    Random rand = new Random(123456);
    final int numTuples;
    /** Maximum value of data_value attribute. */
    double maxValue = 50.0f;
    /** Counts finished writer tasks. */
    AtomicInteger tasksFinished;
    public static final int NOT_MODIFIED = -1;

    /** Shall we start the reader task? */
    public boolean runReader = true;
    /** Shall we start the writer tasks? */
    public boolean runWriter = true;
    /** Print per-task/per-query logs. */
    public boolean verbose = true;
    /** Optional safety timeout (ms) for detecting deadlocks in STANDARD_2PL runs (0 = no timeout). */
    public long maxRuntimeMs = 0;

    /** Active concurrency-control protocol. */
    public final LockProtocol protocol;
    /** Waiting strategy used when protocol == ATOMIC_ACQUIRE (Task 3). */
    public final WaitStrategy waitStrategy;
    /** Centralized lock manager (null in STANDARD_2PL mode). */
    public final LockManager lockManager;
    /** Set to true when a STANDARD_2PL run hits a deadlock timeout / abort signal. */
    public final AtomicBoolean stopRequested = new AtomicBoolean(false);
    public final AtomicBoolean deadlockObserved = new AtomicBoolean(false);

    // ---- Run telemetry ----
    public volatile long startTimeMs = 0;
    public volatile double writerElapsedMs = 0;
    public volatile double totalElapsedMs = 0;
    public Reader readerRef = null;

    /******************* Begin Table and pseudo schema ********************/
    private double[][] tableData;
    static final int DATA_ID = 0;
    static final int DATA_VALUE = 1;
    static final int MODIFIED_BY = 2;

    /******************* Begin SQL isolation levels ********************/
    static final int READ_UN_COMMITED = 0;
    static final int READ_COMMITED = READ_UN_COMMITED + 1;
    static final int REPEATABLE_READ = READ_COMMITED + 1;
    static final int USE_TABLE_LOCKS = REPEATABLE_READ + 1;

    final int isolationLevel;
    static final String[] LOCK_LEVEL_NAMES = { "READ_UN_COMMITED", "READ_COMMITED", "REPEATABLE_READ", "SERIAL" };

    /******************* Begin locking stuff ********************/
    /** Read/Write Semaphore lock for each tuple (used ONLY in STANDARD_2PL mode). */
    private final Semaphore[] rowLocks;
    /** Table lock for serial execution. */
    private final Semaphore table_lock = new Semaphore(1, true);
    long TIME_OUT = 5; // seconds

    /** Original starter constructor (STANDARD_2PL, 5M tuples). */
    public LockingTable(final int isolation_level) {
        this(isolation_level, LockProtocol.STANDARD_2PL, WaitStrategy.EXPONENTIAL_JITTER, DEFAULT_NUM_TUPLES, true);
    }

    /** Convenience constructor for Tasks 2-4 with default 5M tuples. */
    public LockingTable(final int isolation_level, final LockProtocol protocol) {
        this(isolation_level, protocol, WaitStrategy.EXPONENTIAL_JITTER, DEFAULT_NUM_TUPLES, true);
    }

    /** Full constructor allowing custom protocol, wait strategy, and table size (for tests/sweeps). */
    public LockingTable(final int isolation_level,
                        final LockProtocol protocol,
                        final WaitStrategy waitStrategy,
                        final int numTuples,
                        final boolean verbose) {
        this.isolationLevel = isolation_level;
        this.protocol = protocol;
        this.waitStrategy = waitStrategy;
        this.numTuples = numTuples;
        this.verbose = verbose;
        this.lockManager = protocol.usesLockManager() ? new LockManager(protocol) : null;

        if (verbose) {
            System.out.println("Creating Table | isolation=" + LOCK_LEVEL_NAMES[isolation_level]
                    + " | protocol=" + protocol.displayName
                    + (protocol == LockProtocol.ATOMIC_ACQUIRE ? " (" + waitStrategy.displayName + ")" : "")
                    + " | tuples=" + numTuples
                    + " | tasks=" + numTasks
                    + " | queries/task=" + numQueriesPerTask);
        }

        this.tasksFinished = new AtomicInteger(0);
        this.myWriter = new Writer[numTasks];
        this.tableData = new double[numTuples][3];

        // Allocate 5M Semaphores ONLY for the original STANDARD_2PL mode (Task 1)
        this.rowLocks = (protocol == LockProtocol.STANDARD_2PL) ? new Semaphore[numTuples] : null;

        if (verbose) System.out.print("Creating DB ");
        for (int i = 0; i < numTuples; i++) {
            this.tableData[i][DATA_ID] = i;
            this.tableData[i][DATA_VALUE] = rand.nextDouble() * maxValue;
            this.tableData[i][MODIFIED_BY] = NOT_MODIFIED;
            if (this.rowLocks != null) {
                this.rowLocks[i] = new Semaphore(numTasks + 1, true); // +1 so Reader + all Writers can hold read locks
            }
        }
        if (verbose) System.out.println("[DONE]");
    }

    void startWriters(ThreadPoolExecutor executor) {
        for (int i = 0; i < numTasks; i++) {
            myWriter[i] = new Writer(i, this);
        }
        for (Writer task : myWriter) {
            if (verbose) System.out.println("Starting " + task);
            executor.execute(task);
        }
    }

    /**
     * Execute the experiment (Reader + Writers).
     * Thread pool size is numTasks + (runReader ? 1 : 0) so the Reader runs concurrently
     * alongside all Writer tasks instead of waiting in the executor queue.
     */
    public void run() {
        stopRequested.set(false);
        deadlockObserved.set(false);

        if (verbose && !runReader) System.out.println("Not running reader");
        if (verbose && !runWriter) System.out.println("Not running writers");

        int poolSize = (runWriter ? numTasks : 0) + (runReader ? 1 : 0);
        if (poolSize == 0) return;

        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(poolSize);

        long start = System.currentTimeMillis();
        this.startTimeMs = start;

        if (runReader) {
            readerRef = new Reader(this);
            executor.execute(readerRef);
        }
        if (runWriter) {
            startWriters(executor);
        }
        executor.shutdown();

        long deadline = (maxRuntimeMs > 0) ? (start + maxRuntimeMs) : Long.MAX_VALUE;
        while (!executor.isTerminated()) {
            try {
                if (executor.awaitTermination(50, TimeUnit.MILLISECONDS)) {
                    break;
                }
                if (maxRuntimeMs > 0 && System.currentTimeMillis() >= deadline) {
                    deadlockObserved.set(true);
                    stopRequested.set(true);
                    if (verbose) {
                        System.err.println("[TIMEOUT] Deadlock/stall after " + maxRuntimeMs
                                + " ms. Finished: " + tasksFinished.get() + " of " + numTasks);
                    }
                    executor.shutdownNow();
                    executor.awaitTermination(2, TimeUnit.SECONDS);
                    break;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stopRequested.set(true);
                executor.shutdownNow();
                break;
            }
        }

        long stop = System.currentTimeMillis();
        totalElapsedMs = stop - start;
        if (writerElapsedMs == 0) {
            writerElapsedMs = totalElapsedMs;
        }
        if (verbose) {
            System.out.println("[DONE] Task execution after roughly " + totalElapsedMs
                    + " ms | finished: " + tasksFinished.get() + " of " + numTasks
                    + (deadlockObserved.get() ? " [DEADLOCK/TIMEOUT]" : ""));
        }
    }

    public static void main(String[] args) {
        // Choose isolation level (Task 1)
        int isolation_level = REPEATABLE_READ;
        // isolation_level = USE_TABLE_LOCKS;
        // isolation_level = READ_COMMITED;
        // isolation_level = READ_UN_COMMITED;

        // Choose protocol (Task 1-4)
        LockProtocol protocol = LockProtocol.WAIT_FOR_GRAPH;
        // protocol = LockProtocol.STANDARD_2PL;       // Task 1 (reproduces deadlocks!)
        // protocol = LockProtocol.WOUND_WAIT_OLD;     // Task 2.1
        // protocol = LockProtocol.WOUND_WAIT_YOUNG;   // Task 2.2
        // protocol = LockProtocol.ATOMIC_ACQUIRE;     // Task 3

        LockingTable.numTasks = 10;
        LockingTable.numQueriesPerTask = 100;

        LockingTable b = new LockingTable(isolation_level, protocol);
        b.run();
    }

    /**
     * Only for reading. Do not modify the tuple.
     */
    public double[] getTuple(final int tid) {
        return this.tableData[tid];
    }

    /**
     * Update a tuple and return its before-image so rollback() can restore it.
     */
    public double[] update(final int tid, final int task, final double new_value) {
        double[] tuple = this.tableData[tid];
        double[] beforeImage = new double[tuple.length];
        System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);
        tuple[MODIFIED_BY] = task;
        tuple[DATA_VALUE] = new_value;
        if (ADDITIONAL_WRITE_COST > 0) {
            try {
                Thread.sleep(ADDITIONAL_WRITE_COST);
            } catch (InterruptedException e) {
                // Propagate cleanly so caller can check abortRequested / stopRequested
                Thread.currentThread().interrupt();
            }
        }
        return beforeImage;
    }

    /** Restore a tuple from its before-image (caller MUST still hold the write lock on tid). */
    public void restoreOldTupleValues(double[] beforeImage, int tid) {
        double[] tuple = this.tableData[tid];
        System.arraycopy(beforeImage, 0, tuple, 0, tuple.length);
    }

    /** Generate a random tuple value without contending on the shared Random instance. */
    public double randomValue() {
        return ThreadLocalRandom.current().nextDouble() * maxValue;
    }

    /** Exclusively lock the table (USE_TABLE_LOCKS / SERIAL). */
    public void getTableLock() {
        this.table_lock.acquireUninterruptibly();
    }

    public void releaseTableLock() {
        this.table_lock.release();
    }

    // ------------------------------------------------------------------
    // Original Semaphore-based row locking (Task 1: STANDARD_2PL)
    // ------------------------------------------------------------------

    public void getReadLock(final int tid, Transaction t) {
        if (lockManager != null) {
            lockManager.acquireReadLock(tid, t);
            return;
        }
        try {
            while (!this.rowLocks[tid].tryAcquire(TIME_OUT, TimeUnit.SECONDS)) {
                if (stopRequested.get()) {
                    throw new AbortException("Stopped due to timeout");
                }
                deadlockObserved.set(true);
                if (verbose) {
                    System.out.println(t.toString() + " Waiting for read lock of tuple " + tid + " Deadlock?");
                }
            }
            t.readLockGranted(tid);
        } catch (InterruptedException e) {
            if (stopRequested.get()) {
                throw new AbortException("Interrupted due to timeout");
            }
            Thread.currentThread().interrupt();
        }
    }

    public void getWriteLock(final int tid, Transaction t) {
        if (lockManager != null) {
            lockManager.acquireWriteLock(tid, t);
            return;
        }
        try {
            while (!this.rowLocks[tid].tryAcquire(numTasks + 1, TIME_OUT, TimeUnit.SECONDS)) {
                if (stopRequested.get()) {
                    throw new AbortException("Stopped due to timeout");
                }
                deadlockObserved.set(true);
                if (verbose) {
                    System.out.println(t.toString() + " Waiting for write lock of tuple " + tid + " Deadlock?");
                }
            }
            t.writeLockGranted(tid);
        } catch (InterruptedException e) {
            if (stopRequested.get()) {
                throw new AbortException("Interrupted due to timeout");
            }
            Thread.currentThread().interrupt();
        }
    }

    public void releaseReadLock(final int tid) {
        this.rowLocks[tid].release();
    }

    public void releaseWriteLock(final int tid) {
        this.rowLocks[tid].release(numTasks + 1);
    }

    /** Used by tests to verify zero permits leaked in STANDARD_2PL mode. */
    public int availablePermits(final int tid) {
        return this.rowLocks[tid].availablePermits();
    }

    void upgrateReadToWriteLock(final int tid) {
        try {
            Semaphore s = this.rowLocks[tid];
            if (s.availablePermits() == numTasks + 1) {
                System.err.println("I am sure you have no read lock on this tuple " + tid);
            }
            s.acquire(numTasks); // -1 because we already hold one permit for the read lock
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }

    void downgrateWriteToReadLock(final int tid) {
        Semaphore s = this.rowLocks[tid];
        if (s.availablePermits() != 0) {
            System.err.println("There are permits left. So, no one has an exclusive lock " + tid);
        }
        s.release(numTasks);
    }
}

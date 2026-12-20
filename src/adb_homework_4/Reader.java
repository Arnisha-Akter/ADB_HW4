package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Executes two read-only full-table scans per transaction and checks for:
 *  - Dirty / uncommitted reads (modified_by points to an uncommitted Writer)
 *  - Non-repeatable reads (value in Pass 2 differs from Pass 1)
 *
 * Original author: Martin Schaeler (martin.schaeler@kit.edu)
 * Extended for Winter 2026 Homework 4:
 *  - Fixes missing last_stop = stop update
 *  - Tracks exact total anomaly counts without blowing up memory in READ_UN_COMMITED
 *  - Supports cooperative abort & rollback under LockManager (Tasks 2-4)
 */
public class Reader extends Transaction {
    public boolean displayErrors = false;
    final double[] repeatable_read_checking;
    long start, stop, last_stop;
    public volatile int numExecutions = 0;
    public volatile int abortedExecutions = 0;
    public volatile long totalUncommitted = 0;
    public volatile long totalNonRepeatable = 0;
    public volatile double avgExecMs = 0;

    private static final int MAX_STORED_SAMPLES = 1000;
    ArrayList<UncommittedReads> un_commited = new ArrayList<UncommittedReads>();
    ArrayList<NonRepeatableReads> non_repeatable = new ArrayList<NonRepeatableReads>();

    /** Task 1 REPEATABLE_READ: read locks [0, pass2Released) were already released in pass 2. */
    private int pass2Released = 0;

    // Per-transaction counters (discarded if this pass is aborted)
    private long iterUncommitted = 0;
    private long iterNonRepeatable = 0;

    final LockingTable table;

    public Reader(LockingTable t) {
        this.table = t;
        this.repeatable_read_checking = new double[table.numTuples];
    }

    @Override
    public boolean isReader() {
        return true;
    }

    @Override
    public void run() {
        ownerThread = Thread.currentThread();
        start = System.currentTimeMillis();
        last_stop = start;

        // Assign initial timestamp once for favor-young so Reader doesn't starve older Writers forever
        ensureTimestamp();

        while (table.tasksFinished.get() < LockingTable.numTasks && !table.stopRequested.get()) {
            // Task 3 starvation avoidance: if an atomic writer has failed too often, do not start
            // the next scan (which would grab read locks on the whole table again) until it got in.
            if (table.lockManager != null && table.protocol == LockProtocol.ATOMIC_ACQUIRE) {
                while (table.lockManager.hasStarvingWriters()
                        && table.tasksFinished.get() < LockingTable.numTasks
                        && !table.stopRequested.get()) {
                    try {
                        Thread.sleep(1);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (table.tasksFinished.get() >= LockingTable.numTasks || table.stopRequested.get()) {
                    break;
                }
            }
            iterUncommitted = 0;
            iterNonRepeatable = 0;
            begin_of_transaction();
            if (table.protocol == LockProtocol.WOUND_WAIT_OLD) {
                // Keep original timestamp if already aborted (starvation freedom);
                // fresh timestamp for each new committed transaction loop is handled after commit.
                ensureTimestamp();
            }

            try {
                if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
                    table.getTableLock();
                    try {
                        read();
                    } finally {
                        table.releaseTableLock();
                    }
                } else if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
                    read_repeatable();
                } else if (table.isolationLevel == LockingTable.READ_COMMITED) {
                    read_commited();
                } else if (table.isolationLevel == LockingTable.READ_UN_COMMITED) {
                    read();
                } else {
                    System.err.println("ISOLATION_LEVEL=" + table.isolationLevel + " currently not supported.");
                    return;
                }
            } catch (AbortException e) {
                rollback();
                if (table.stopRequested.get()) {
                    break;
                }
                abortedExecutions++;
                if (table.lockManager != null) {
                    table.lockManager.recordAbort(this);
                }
                if (table.verbose) {
                    System.err.println("Reader ABORTED (abort #" + abortedExecutions + "): " + e.getMessage() + " -> retrying");
                }
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextLong(2L, 8L));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
                continue;
            }

            stop = System.currentTimeMillis();
            numExecutions++;
            totalUncommitted += iterUncommitted;
            totalNonRepeatable += iterNonRepeatable;
            long iterMs = stop - last_stop;
            avgExecMs = (double) (stop - start) / numExecutions;
            last_stop = stop;

            if (table.protocol == LockProtocol.WOUND_WAIT_OLD
                    || table.protocol == LockProtocol.WAIT_FOR_GRAPH) {
                // New transaction iteration gets a fresh timestamp & reset abort count after committing
                // (prevents a looping Reader from permanently staying the oldest transaction).
                assignNewTimestamp();
                abortCount.set(0);
            }

            if (table.verbose) {
                System.out.println("Reader finished query " + (numExecutions - 1)
                        + " needed " + iterMs + " ms, avg run time is " + String.format("%.1f", avgExecMs) + " ms");
                if (iterUncommitted > 0) {
                    if (table.isolationLevel <= LockingTable.READ_UN_COMMITED) {
                        System.out.println("Found un_commited data " + iterUncommitted
                                + " (total " + totalUncommitted + ") [OK for this level]");
                    } else {
                        System.err.println("Found un_commited data " + iterUncommitted
                                + " (total " + totalUncommitted + ") [VIOLATION!]");
                    }
                }
                if (iterNonRepeatable > 0) {
                    if (table.isolationLevel < LockingTable.REPEATABLE_READ) {
                        System.out.println("Found non_repeatable reads " + iterNonRepeatable
                                + " (total " + totalNonRepeatable + ") [OK for this level]");
                    } else {
                        System.err.println("Found non_repeatable reads " + iterNonRepeatable
                                + " (total " + totalNonRepeatable + ") [VIOLATION!]");
                    }
                }
            }
        }
    }

    void read_commited() {
        LockManager lm = table.lockManager;
        // First full-table scan (acquire -> read -> release per tuple)
        for (int tid = 0; tid < table.numTuples; tid++) {
            if (lm != null) {
                lm.acquireSequentialReadLock(tid, this);
                check_query_1(tid);
                lm.releaseSequentialReadLock(tid, this);
            } else {
                table.getReadLock(tid, this);
                check_query_1(tid);
                table.releaseReadLock(tid);
                readLockReleasedLast();
            }
        }
        // Second full-table scan
        for (int tid = 0; tid < table.numTuples; tid++) {
            if (lm != null) {
                lm.acquireSequentialReadLock(tid, this);
                check_query_2(tid);
                lm.releaseSequentialReadLock(tid, this);
            } else {
                table.getReadLock(tid, this);
                check_query_2(tid);
                table.releaseReadLock(tid);
                readLockReleasedLast();
            }
        }
    }

    void read_repeatable() {
        LockManager lm = table.lockManager;
        if (lm != null) {
            // Pass 1: acquire sequential read locks and hold until Pass 2 reads each tuple
            for (int tid = 0; tid < table.numTuples; tid++) {
                lm.acquireSequentialReadLock(tid, this);
                check_query_1(tid);
            }
            // Pass 2: verify repeatability, then release read lock (strict shrinking phase)
            for (int tid = 0; tid < table.numTuples; tid++) {
                if (isAbortRequested()) {
                    throw new AbortException("Reader aborted in pass 2");
                }
                check_query_2(tid);
                lm.releaseSequentialReadLock(tid, this);
            }
        } else {
            // Original Task 1 Semaphore-based REPEATABLE_READ
            for (int tid = 0; tid < table.numTuples; tid++) {
                table.getReadLock(tid, this);
                check_query_1(tid);
            }
            for (int tid = 0; tid < table.numTuples; tid++) {
                check_query_2(tid);
                table.releaseReadLock(tid);
                pass2Released = tid + 1; // rollback() must not release these a second time
            }
            clearRecordedReadLocks();
            pass2Released = 0;
        }
    }

    void check_query_1(final int tid) {
        double[] tuple = table.getTuple(tid);
        double check = tuple[LockingTable.DATA_VALUE];
        repeatable_read_checking[tid] = check;
        int modified_by = (int) tuple[LockingTable.MODIFIED_BY];
        if (modified_by != LockingTable.NOT_MODIFIED) {
            Writer w = table.myWriter[modified_by];
            if (w != null && !w.comitted.get()) {
                iterUncommitted++;
                if (displayErrors && iterUncommitted <= 20) {
                    System.err.println("Seeing non comitted values of task " + modified_by + " at " + tid);
                }
                if (un_commited.size() < MAX_STORED_SAMPLES) {
                    this.un_commited.add(new UncommittedReads(numExecutions, tid, modified_by));
                }
            }
        }
    }

    private void check_query_2(final int tid) {
        double[] tuple = table.getTuple(tid);
        double check = tuple[LockingTable.DATA_VALUE];
        if (check != repeatable_read_checking[tid]) {
            iterNonRepeatable++;
            if (displayErrors && iterNonRepeatable <= 20) {
                System.err.println("Found non-repeatable read at " + tid + " issued by " + tuple[LockingTable.MODIFIED_BY]);
            }
            if (non_repeatable.size() < MAX_STORED_SAMPLES) {
                this.non_repeatable.add(new NonRepeatableReads(numExecutions, tid));
            }
        }
        int modified_by = (int) tuple[LockingTable.MODIFIED_BY];
        if (modified_by != LockingTable.NOT_MODIFIED) {
            Writer w = table.myWriter[modified_by];
            if (w != null && !w.comitted.get()) {
                iterUncommitted++;
                if (displayErrors && iterUncommitted <= 20) {
                    System.err.println("Seeing non comitted values of task " + modified_by + " at " + tid);
                }
                if (un_commited.size() < MAX_STORED_SAMPLES) {
                    this.un_commited.add(new UncommittedReads(numExecutions, tid, modified_by));
                }
            }
        }
    }

    private void read() {
        for (int tid = 0; tid < table.numTuples; tid++) {
            check_query_1(tid);
        }
        for (int tid = 0; tid < table.numTuples; tid++) {
            check_query_2(tid);
        }
    }

    class UncommittedReads {
        final int num_executions, tid, modified_by;

        public UncommittedReads(int num_executions, int tid, int modified_by) {
            this.tid = tid;
            this.num_executions = num_executions;
            this.modified_by = modified_by;
        }

        public String toString() {
            return "Seeing non comitted values of task " + modified_by + " at " + tid;
        }
    }

    class NonRepeatableReads {
        final int num_executions, tid;

        public NonRepeatableReads(int num_executions, int tid) {
            this.tid = tid;
            this.num_executions = num_executions;
        }

        public String toString() {
            return "Found non-repeatable read at " + tid;
        }
    }

    @Override
    public boolean rollback() {
        if (!myWriteLocks.isEmpty()) {
            System.err.println("rollback(): Readers should not hold write locks");
        }
        if (table.lockManager != null) {
            table.lockManager.releaseAllSequentialReadLocks(this);
            if (!myReadLocks.isEmpty()) {
                table.lockManager.releaseAllReadLocks(myReadLocks, this);
            }
        } else {
            // Skip locks already released during pass 2 (releasing them again would add extra
            // permits to the Semaphore and silently break the lock afterwards).
            for (int i = pass2Released; i < myReadLocks.size(); i++) {
                this.table.releaseReadLock(myReadLocks.get(i));
            }
            pass2Released = 0;
        }
        clearRecordedReadLocks();
        isRolledBack.set(true);
        Thread.interrupted();
        return true;
    }
}

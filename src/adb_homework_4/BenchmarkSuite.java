package adb_homework_4;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/**
 * Automated experiment & benchmark suite covering all four tasks of Homework 4.
 *
 * Modes:
 *   --task1   All 4 SQL isolation levels + sweep for smallest deadlock-free numTasks
 *   --task2   Timestamp deadlock avoidance (Favor Old vs Favor Young) vs Task 1
 *   --task3   Atomic lock-acquisition waiting strategies + Task 2 vs Task 3 sweep
 *   --task4   Wait-For Graph deadlock resolution + head-to-head comparison
 *   --all     Run Tasks 1-4 in order
 *
 * All results are appended to results/hw4_results.csv.
 */
public class BenchmarkSuite {

    private static final String CSV_PATH = "results/hw4_results.csv";

    public static void main(String[] args) {
        Locale.setDefault(Locale.US);
        String mode = args.length > 0 ? args[0] : "--all";

        // Fresh CSV header when running --all
        if ("--all".equals(mode)) {
            File f = new File(CSV_PATH);
            if (f.exists()) f.delete();
        }

        switch (mode) {
            case "--task1": runTask1(); break;
            case "--task2": runTask2(); break;
            case "--task3": runTask3(); break;
            case "--task4": runTask4(); break;
            case "--all":
                runTask1();
                runTask2();
                runTask3();
                runTask4();
                break;
            default:
                System.out.println("Usage: BenchmarkSuite [--task1 | --task2 | --task3 | --task4 | --all]");
        }
    }

    // ------------------------------------------------------------------
    // Task 1: All 4 SQL isolation levels & deadlock threshold sweep
    // ------------------------------------------------------------------
    static void runTask1() {
        System.out.println("\n======================================================================");
        System.out.println(" TASK 1a: All 4 SQL Isolation Levels (5,000,000 tuples, 10 writers, 100 q/task)");
        System.out.println("======================================================================");
        printHeader();

        int[] levels = {
            LockingTable.READ_UN_COMMITED,
            LockingTable.READ_COMMITED,
            LockingTable.REPEATABLE_READ,
            LockingTable.USE_TABLE_LOCKS
        };

        for (int lvl : levels) {
            // Note: For REPEATABLE_READ under STANDARD_2PL, 15s timeout catches deadlocks cleanly
            long timeout = (lvl == LockingTable.REPEATABLE_READ) ? 15_000L : 60_000L;
            runExperiment("T1a_" + LockingTable.LOCK_LEVEL_NAMES[lvl],
                    lvl, LockProtocol.STANDARD_2PL, WaitStrategy.FIXED_SHORT,
                    5_000_000, 10, 100, 10L, true, timeout);
        }

        System.out.println("\n----------------------------------------------------------------------");
        System.out.println(" TASK 1b: Smallest numTasks without deadlocks (REPEATABLE_READ, 5M tuples, writers+reader)");
        System.out.println("----------------------------------------------------------------------");
        printHeader();

        // Small numQueriesPerTask values matter most: with q = 1 a writer never waits while it
        // holds a lock, so it cannot be part of a cycle. The Reader in REPEATABLE_READ keeps read
        // locks on its whole scanned prefix, so for q >= 2 even ONE writer can deadlock with it.
        int[] qptValues = { 1, 2, 5, 10, 50, 100 };
        int[] taskValues = { 1, 2, 5, 10 };
        for (int qpt : qptValues) {
            for (int tasks : taskValues) {
                runExperiment("T1b_q" + qpt + "_t" + tasks,
                        LockingTable.REPEATABLE_READ, LockProtocol.STANDARD_2PL, WaitStrategy.FIXED_SHORT,
                        5_000_000, tasks, qpt, 5L, true, 12_000L);
            }
        }

        System.out.println("\n----------------------------------------------------------------------");
        System.out.println(" TASK 1b (writers only, high contention: 1000 tuples to isolate W-W deadlocks)");
        System.out.println("----------------------------------------------------------------------");
        printHeader();
        for (int tasks : new int[] { 1, 2, 3, 4, 6 }) {
            runExperiment("T1b_WW_t" + tasks,
                    LockingTable.REPEATABLE_READ, LockProtocol.STANDARD_2PL, WaitStrategy.FIXED_SHORT,
                    1_000, tasks, 50, 5L, false, 8_000L);
        }
    }

    // ------------------------------------------------------------------
    // Task 2: Timestamp-based Deadlock Avoidance (Old vs Young)
    // ------------------------------------------------------------------
    static void runTask2() {
        System.out.println("\n======================================================================");
        System.out.println(" TASK 2: Timestamp Deadlock Avoidance (5,000,000 tuples, 10 writers, 100 q/task)");
        System.out.println("======================================================================");
        printHeader();

        runExperiment("T2_5M_SERIAL",
                LockingTable.USE_TABLE_LOCKS, LockProtocol.STANDARD_2PL, WaitStrategy.FIXED_SHORT,
                5_000_000, 10, 100, 10L, true, 60_000L);
        runExperiment("T2_5M_WOUND_WAIT_OLD",
                LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_OLD, WaitStrategy.FIXED_SHORT,
                5_000_000, 10, 100, 10L, true, 60_000L);
        runExperiment("T2_5M_WOUND_WAIT_YOUNG",
                LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_YOUNG, WaitStrategy.FIXED_SHORT,
                5_000_000, 10, 100, 10L, true, 60_000L);

        System.out.println("\n----------------------------------------------------------------------");
        System.out.println(" TASK 2 (High contention W-W + R: 2,000 tuples, 10 writers, 80 q/task, write=5ms)");
        System.out.println("----------------------------------------------------------------------");
        printHeader();
        runExperiment("T2_HC_WOUND_WAIT_OLD",
                LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_OLD, WaitStrategy.FIXED_SHORT,
                2_000, 10, 80, 5L, true, 60_000L);
        runExperiment("T2_HC_WOUND_WAIT_YOUNG",
                LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_YOUNG, WaitStrategy.FIXED_SHORT,
                2_000, 10, 80, 5L, true, 60_000L);
    }

    // ------------------------------------------------------------------
    // Task 3: Atomic Lock-Acquisition Phase + Waiting Strategies
    // ------------------------------------------------------------------
    static void runTask3() {
        System.out.println("\n======================================================================");
        System.out.println(" TASK 3a: Waiting Strategies Comparison (2,000 tuples, 10 writers, 80 q/task, write=5ms)");
        System.out.println("======================================================================");
        printHeader();

        for (WaitStrategy ws : WaitStrategy.values()) {
            runExperiment("T3a_WS_" + ws.name(),
                    LockingTable.REPEATABLE_READ, LockProtocol.ATOMIC_ACQUIRE, ws,
                    2_000, 10, 80, 5L, false, 60_000L);
        }

        System.out.println("\n----------------------------------------------------------------------");
        System.out.println(" TASK 3b: Task 2 vs Task 3 across numQueriesPerTask (2,000 tuples, 10 writers, write=3ms)");
        System.out.println("----------------------------------------------------------------------");
        printHeader();

        int[] qptSweep = { 25, 50, 100, 200 };
        for (int qpt : qptSweep) {
            runExperiment("T3b_OLD_q" + qpt,
                    LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_OLD, WaitStrategy.EXPONENTIAL_JITTER,
                    2_000, 10, qpt, 3L, false, 60_000L);
            runExperiment("T3b_YOUNG_q" + qpt,
                    LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_YOUNG, WaitStrategy.EXPONENTIAL_JITTER,
                    2_000, 10, qpt, 3L, false, 60_000L);
            runExperiment("T3b_ATOMIC_q" + qpt,
                    LockingTable.REPEATABLE_READ, LockProtocol.ATOMIC_ACQUIRE, WaitStrategy.EXPONENTIAL_JITTER,
                    2_000, 10, qpt, 3L, false, 60_000L);
        }

        System.out.println("\n----------------------------------------------------------------------");
        System.out.println(" TASK 3c: Atomic Acquire with Reader (5,000,000 tuples, 10 writers, 100 q/task, write=10ms)");
        System.out.println("----------------------------------------------------------------------");
        printHeader();
        runExperiment("T3c_5M_ATOMIC_EXP",
                LockingTable.REPEATABLE_READ, LockProtocol.ATOMIC_ACQUIRE, WaitStrategy.EXPONENTIAL_JITTER,
                5_000_000, 10, 100, 10L, true, 60_000L);
    }

    // ------------------------------------------------------------------
    // Task 4: Wait-For Graph Deadlock Resolution & Head-to-Head Comparison
    // ------------------------------------------------------------------
    static void runTask4() {
        System.out.println("\n======================================================================");
        System.out.println(" TASK 4: Wait-For Graph Deadlock Resolution (5M tuples & High Contention)");
        System.out.println("======================================================================");
        printHeader();

        // Standard 5M-tuple run with Reader
        runExperiment("T4_5M_WFG",
                LockingTable.REPEATABLE_READ, LockProtocol.WAIT_FOR_GRAPH, WaitStrategy.EXPONENTIAL_JITTER,
                5_000_000, 10, 100, 10L, true, 60_000L);

        // Head-to-head high-contention comparison (2,000 tuples, 10 writers + 1 reader, 100 q/task, write=5ms)
        System.out.println("\n----------------------------------------------------------------------");
        System.out.println(" HEAD-TO-HEAD (2,000 tuples, 10 writers + Reader, 100 q/task, write=5ms)");
        System.out.println("----------------------------------------------------------------------");
        printHeader();

        runExperiment("H2H_SERIAL",
                LockingTable.USE_TABLE_LOCKS, LockProtocol.STANDARD_2PL, WaitStrategy.FIXED_SHORT,
                2_000, 10, 100, 5L, true, 60_000L);
        runExperiment("H2H_WOUND_WAIT_OLD",
                LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_OLD, WaitStrategy.FIXED_SHORT,
                2_000, 10, 100, 5L, true, 60_000L);
        runExperiment("H2H_WOUND_WAIT_YOUNG",
                LockingTable.REPEATABLE_READ, LockProtocol.WOUND_WAIT_YOUNG, WaitStrategy.FIXED_SHORT,
                2_000, 10, 100, 5L, true, 60_000L);
        runExperiment("H2H_ATOMIC_EXP",
                LockingTable.REPEATABLE_READ, LockProtocol.ATOMIC_ACQUIRE, WaitStrategy.EXPONENTIAL_JITTER,
                2_000, 10, 100, 5L, true, 60_000L);
        runExperiment("H2H_WFG",
                LockingTable.REPEATABLE_READ, LockProtocol.WAIT_FOR_GRAPH, WaitStrategy.EXPONENTIAL_JITTER,
                2_000, 10, 100, 5L, true, 60_000L);
    }

    // ------------------------------------------------------------------
    // Runner & CSV helper
    // ------------------------------------------------------------------

    static void printHeader() {
        System.out.printf("%-26s %5s %5s %8s %7s %5s %7s %7s %7s %7s %7s %6s %s%n",
                "Experiment", "Tasks", "Q/T", "TotalMs", "WritMs", "RRun", "RAvgMs",
                "Dirty", "NonRep", "Aborts", "MaxAbr", "Fin", "Status");
    }

    static void runExperiment(String name, int isolation, LockProtocol protocol, WaitStrategy ws,
                              int tuples, int tasks, int qpt, long writeCostMs,
                              boolean runReader, long maxRuntimeMs) {
        Transaction.resetCounters();
        LockingTable.numTasks = tasks;
        LockingTable.numQueriesPerTask = qpt;
        LockingTable.ADDITIONAL_WRITE_COST = writeCostMs;

        LockingTable table = new LockingTable(isolation, protocol, ws, tuples, false);
        table.runReader = runReader;
        table.runWriter = true;
        table.maxRuntimeMs = maxRuntimeMs;
        table.TIME_OUT = 2; // fast deadlock message reporting in Task 1

        table.run();

        int fin = table.tasksFinished.get();
        int rRuns = (table.readerRef != null) ? table.readerRef.numExecutions : 0;
        double rAvg = (table.readerRef != null) ? table.readerRef.avgExecMs : 0.0;
        long dirty = (table.readerRef != null) ? table.readerRef.totalUncommitted : 0;
        long nonRep = (table.readerRef != null) ? table.readerRef.totalNonRepeatable : 0;
        long aborts = (table.lockManager != null) ? table.lockManager.getAbortedTransactions() : 0;
        long maxAb = (table.lockManager != null) ? table.lockManager.getMaxAbortsPerTx() : 0;
        long wounds = (table.lockManager != null) ? table.lockManager.getWoundsIssued() : 0;
        long deadlocks = (table.lockManager != null) ? table.lockManager.getDeadlocksDetected() : 0;
        long atomicFails = (table.lockManager != null) ? table.lockManager.getAtomicFailures() : 0;
        int leaked = (table.lockManager != null) ? table.lockManager.getActiveLockCount() : 0;
        // Only a run that did not finish within maxRuntimeMs is a deadlock. deadlockObserved alone
        // just means some lock wait took longer than TIME_OUT (e.g. a writer waiting for the
        // Reader's REPEATABLE_READ scan), which can be a long but legal wait.
        boolean dl = fin < tasks;
        String status = dl ? "DEADLOCK"
                : (leaked > 0 ? "LEAK(" + leaked + ")"
                : (table.deadlockObserved.get() ? "OK_LONG_WAIT" : "OK"));

        System.out.printf("%-26s %5d %5d %8.0f %7.0f %5d %7.1f %7d %7d %7d %7d %2d/%-3d %s%n",
                name, tasks, qpt, table.totalElapsedMs, table.writerElapsedMs,
                rRuns, rAvg, dirty, nonRep, aborts, maxAb, fin, tasks, status);

        appendCsv(name, LockingTable.LOCK_LEVEL_NAMES[isolation], protocol.name(), ws.name(),
                tuples, tasks, qpt, writeCostMs, runReader,
                table.totalElapsedMs, table.writerElapsedMs, rRuns, rAvg,
                dirty, nonRep, aborts, maxAb, wounds, deadlocks, atomicFails, fin, leaked, status);

        // Help GC release 5M-tuple tables between experiments
        table = null;
        System.gc();
    }

    private static void appendCsv(String name, String isolation, String protocol, String ws,
                                  int tuples, int tasks, int qpt, long writeCostMs, boolean runReader,
                                  double totalMs, double writerMs, int rRuns, double rAvgMs,
                                  long dirty, long nonRep, long aborts, long maxAb,
                                  long wounds, long deadlocks, long atomicFails,
                                  int finished, int leaked, String status) {
        File f = new File(CSV_PATH);
        if (f.getParentFile() != null) f.getParentFile().mkdirs();
        boolean header = !f.exists();
        try (PrintWriter w = new PrintWriter(new FileWriter(f, true))) {
            if (header) {
                w.println("timestamp,experiment,isolation,protocol,wait_strategy,tuples,tasks,queries_per_task,"
                        + "write_cost_ms,run_reader,total_ms,writer_ms,reader_runs,reader_avg_ms,"
                        + "dirty_reads,non_repeatable_reads,aborts,max_aborts_per_tx,wounds,deadlocks_detected,"
                        + "atomic_failures,finished,leaked_locks,status");
            }
            w.printf("%s,%s,%s,%s,%s,%d,%d,%d,%d,%b,%.1f,%.1f,%d,%.2f,%d,%d,%d,%d,%d,%d,%d,%d,%d,%s%n",
                    LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME),
                    name, isolation, protocol, ws, tuples, tasks, qpt, writeCostMs, runReader,
                    totalMs, writerMs, rRuns, rAvgMs, dirty, nonRep, aborts, maxAb,
                    wounds, deadlocks, atomicFails, finished, leaked, status);
        } catch (IOException e) {
            System.err.println("Could not write " + CSV_PATH + ": " + e.getMessage());
        }
    }
}

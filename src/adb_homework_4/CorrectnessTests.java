package adb_homework_4;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Automated correctness test suite for Tasks 1-4 (Task 4.5: "what to implement first and how to test").
 *
 * Tests:
 *  1. WaitForGraph unit tests (empty, self-loop, DAG, 2-cycle, 3-cycle, edge removal, node removal)
 *  2. Rollback before-image restoration & lock release verification
 *  3. Deterministic 2-writer deadlock tests under WOUND_WAIT_OLD, WOUND_WAIT_YOUNG, ATOMIC_ACQUIRE, WAIT_FOR_GRAPH
 *  4. Multi-reader + writer conflict & WFG cycle test
 *  5. Starvation protection test in WFG victim selection
 *  6. High-contention concurrent integrity stress tests (zero dirty reads, zero non-repeatable reads, zero leaked locks)
 */
public class CorrectnessTests {

    private static int passed = 0;
    private static int failed = 0;

    static class DummyTx extends Transaction {
        final String name;
        DummyTx(String name) { this.name = name; }
        @Override public void run() {}
        @Override public boolean rollback() { return true; }
        @Override public String toString() { return name; }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== HW4 Automated Correctness Tests ===");

        runTest("WFG: acyclic & self-loop", CorrectnessTests::testWfgAcyclicAndSelfLoop);
        runTest("WFG: 2-node & 3-node cycles", CorrectnessTests::testWfgCycles);
        runTest("WFG: edge & node removal clears cycles", CorrectnessTests::testWfgRemoval);
        runTest("WFG: diamond DAG has no false cycle", CorrectnessTests::testWfgDiamondDag);
        runTest("WFG: victim selection & starvation protection", CorrectnessTests::testWfgVictimSelection);
        runTest("Rollback: restores before-images & releases locks", CorrectnessTests::testRollbackRestoresState);
        runTest("Deterministic deadlock: WOUND_WAIT_OLD", () -> testDeterministicDeadlock(LockProtocol.WOUND_WAIT_OLD));
        runTest("Deterministic deadlock: WOUND_WAIT_YOUNG", () -> testDeterministicDeadlock(LockProtocol.WOUND_WAIT_YOUNG));
        runTest("Deterministic deadlock: ATOMIC_ACQUIRE", () -> testDeterministicDeadlock(LockProtocol.ATOMIC_ACQUIRE));
        runTest("Deterministic deadlock: WAIT_FOR_GRAPH", () -> testDeterministicDeadlock(LockProtocol.WAIT_FOR_GRAPH));
        runTest("Concurrent stress: WOUND_WAIT_OLD", () -> testConcurrentStress(LockProtocol.WOUND_WAIT_OLD, 12, 80, 150));
        runTest("Concurrent stress: WOUND_WAIT_YOUNG", () -> testConcurrentStress(LockProtocol.WOUND_WAIT_YOUNG, 12, 80, 150));
        runTest("Concurrent stress: ATOMIC_ACQUIRE", () -> testConcurrentStress(LockProtocol.ATOMIC_ACQUIRE, 12, 40, 150));
        runTest("Concurrent stress: WAIT_FOR_GRAPH", () -> testConcurrentStress(LockProtocol.WAIT_FOR_GRAPH, 12, 80, 150));
        // Reproduces H2H_ATOMIC_EXP: back-to-back REPEATABLE_READ Reader used to starve atomic writers.
        runTest("Atomic writers do not starve behind the Reader",
                () -> testConcurrentStress(LockProtocol.ATOMIC_ACQUIRE, 10, 100, 2000, 5L, WaitStrategy.EXPONENTIAL_JITTER));

        System.out.println("=== Summary: " + passed + " passed, " + failed + " failed ===");
        if (failed > 0) {
            System.exit(1);
        }
    }

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void runTest(String name, ThrowingRunnable r) {
        try {
            r.run();
            passed++;
            System.out.println("  [PASS] " + name);
        } catch (Throwable t) {
            failed++;
            System.err.println("  [FAIL] " + name + " -> " + t.getMessage());
            t.printStackTrace(System.err);
        }
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    private static void assertEquals(long expected, long actual, String msg) {
        if (expected != actual) throw new AssertionError(msg + " (expected=" + expected + ", actual=" + actual + ")");
    }

    // ------------------------------------------------------------------
    // 1. WaitForGraph Unit Tests
    // ------------------------------------------------------------------

    private static void testWfgAcyclicAndSelfLoop() {
        WaitForGraph g = new WaitForGraph();
        DummyTx t1 = new DummyTx("T1");
        DummyTx t2 = new DummyTx("T2");
        g.addEdge(t1, t1); // self-loop must be ignored
        assertEquals(0, g.edgeCount(), "Self-loop should not create an edge");
        assertTrue(g.findCycleFrom(t1.getTxId()).isEmpty(), "Empty graph should have no cycle");

        g.addEdge(t1, t2);
        assertEquals(1, g.edgeCount(), "Should have 1 edge");
        assertTrue(g.findCycleFrom(t1.getTxId()).isEmpty(), "Single edge should have no cycle");
    }

    private static void testWfgCycles() {
        WaitForGraph g = new WaitForGraph();
        DummyTx t1 = new DummyTx("T1");
        DummyTx t2 = new DummyTx("T2");
        DummyTx t3 = new DummyTx("T3");

        g.addEdge(t1, t2);
        g.addEdge(t2, t1);
        List<Transaction> c2 = g.findCycleFrom(t2.getTxId());
        assertEquals(2, c2.size(), "2-cycle should contain 2 nodes");

        g.clear();
        g.addEdge(t1, t2);
        g.addEdge(t2, t3);
        g.addEdge(t3, t1);
        List<Transaction> c3 = g.findCycleFrom(t3.getTxId());
        assertEquals(3, c3.size(), "3-cycle should contain 3 nodes");
    }

    private static void testWfgRemoval() {
        WaitForGraph g = new WaitForGraph();
        DummyTx t1 = new DummyTx("T1");
        DummyTx t2 = new DummyTx("T2");
        DummyTx t3 = new DummyTx("T3");

        g.addEdge(t1, t2);
        g.addEdge(t2, t3);
        g.addEdge(t3, t1);
        assertEquals(3, g.edgeCount(), "3 edges before removal");

        g.clearOutgoingEdges(t2.getTxId());
        assertTrue(g.findAnyCycle().isEmpty(), "Clearing outgoing edge of T2 should break cycle");

        g.addEdge(t2, t3);
        assertEquals(3, g.findCycleFrom(t2.getTxId()).size(), "Cycle restored");

        g.removeNode(t1.getTxId());
        assertEquals(0, g.findAnyCycle().size(), "Removing node T1 should break cycle");
        assertEquals(2, g.nodeCount(), "2 nodes should remain");
        assertEquals(1, g.edgeCount(), "Only T2->T3 edge should remain");
    }

    private static void testWfgDiamondDag() {
        WaitForGraph g = new WaitForGraph();
        DummyTx a = new DummyTx("A");
        DummyTx b = new DummyTx("B");
        DummyTx c = new DummyTx("C");
        DummyTx d = new DummyTx("D");
        g.addEdge(a, b);
        g.addEdge(a, c);
        g.addEdge(b, d);
        g.addEdge(c, d);
        assertTrue(g.findCycleFrom(a.getTxId()).isEmpty(), "Diamond DAG must NOT trigger a false cycle");
    }

    private static void testWfgVictimSelection() {
        LockManager lm = new LockManager(LockProtocol.WAIT_FOR_GRAPH);
        DummyTx oldTx = new DummyTx("Old");
        DummyTx midTx = new DummyTx("Mid");
        DummyTx youngTx = new DummyTx("Young");
        oldTx.ensureTimestamp();
        midTx.ensureTimestamp();
        youngTx.ensureTimestamp();

        // Give oldTx 1 write lock, midTx 5 write locks, youngTx 2 write locks
        oldTx.writeLockGranted(1);
        for (int i = 0; i < 5; i++) midTx.writeLockGranted(10 + i);
        for (int i = 0; i < 2; i++) youngTx.writeLockGranted(20 + i);

        // Old should be protected; young (cost 20) < mid (cost 50) -> young selected
        Transaction v1 = lm.selectVictim(List.of(oldTx, midTx, youngTx));
        assertTrue(v1 == youngTx, "Expected youngTx (lowest cost, non-oldest) to be victim, got " + v1);

        // Now mark youngTx as starved (abortCount == STARVATION_THRESHOLD)
        for (int i = 0; i < LockManager.STARVATION_THRESHOLD; i++) {
            youngTx.incrementAbortCount();
        }
        // Only oldTx & midTx are eligible; oldTx is protected -> midTx MUST be chosen
        Transaction v2 = lm.selectVictim(List.of(oldTx, midTx, youngTx));
        assertTrue(v2 == midTx, "Expected midTx to be victim when youngTx is starved, got " + v2);
    }

    // ------------------------------------------------------------------
    // 2. Rollback Before-Image Restoration Test
    // ------------------------------------------------------------------

    private static void testRollbackRestoresState() {
        Transaction.resetCounters();
        LockingTable.numTasks = 1;
        LockingTable.numQueriesPerTask = 5;
        long savedCost = LockingTable.ADDITIONAL_WRITE_COST;
        LockingTable.ADDITIONAL_WRITE_COST = 0;
        try {
            LockingTable t = new LockingTable(LockingTable.REPEATABLE_READ, LockProtocol.WAIT_FOR_GRAPH,
                    WaitStrategy.FIXED_SHORT, 100, false);

            double[] origVals = new double[5];
            double[] origMod = new double[5];
            for (int i = 0; i < 5; i++) {
                double[] row = t.getTuple(i);
                origVals[i] = row[LockingTable.DATA_VALUE];
                origMod[i] = row[LockingTable.MODIFIED_BY];
            }

            Writer w = new Writer(0, t);
            w.begin_of_transaction();
            for (int i = 0; i < 5; i++) {
                t.lockManager.acquireWriteLock(i, w);
                w.beforeImages.add(t.update(i, 0, 999.0 + i));
                w.updatedTids.add(i);
            }
            // Call the REAL Writer.rollback(): restores before-images, then releases all locks.
            w.rollback();
            assertEquals(0, w.myWriteLocks().size(), "Writer must not record any lock after rollback");

            for (int i = 0; i < 5; i++) {
                double[] row = t.getTuple(i);
                assertEquals(Double.doubleToLongBits(origVals[i]), Double.doubleToLongBits(row[LockingTable.DATA_VALUE]),
                        "DATA_VALUE mismatch after rollback on tuple " + i);
                assertEquals(Double.doubleToLongBits(origMod[i]), Double.doubleToLongBits(row[LockingTable.MODIFIED_BY]),
                        "MODIFIED_BY mismatch after rollback on tuple " + i);
            }
            assertEquals(0, t.lockManager.getActiveLockCount(), "All locks must be released after rollback");
            assertEquals(0, t.lockManager.getWfgNodeCount(), "WFG must be empty after rollback");
        } finally {
            LockingTable.ADDITIONAL_WRITE_COST = savedCost;
        }
    }

    // ------------------------------------------------------------------
    // 3. Deterministic 2-Writer Deadlock Resolution Test
    // ------------------------------------------------------------------

    private static void testDeterministicDeadlock(LockProtocol protocol) throws Exception {
        Transaction.resetCounters();
        LockingTable.numTasks = 2;
        LockingTable.numQueriesPerTask = 2;
        long savedCost = LockingTable.ADDITIONAL_WRITE_COST;
        LockingTable.ADDITIONAL_WRITE_COST = 5;

        try {
            LockingTable t = new LockingTable(LockingTable.REPEATABLE_READ, protocol,
                    WaitStrategy.RANDOM_UNIFORM, 100, false);

            Writer w1 = new Writer(0, t);
            Writer w2 = new Writer(1, t);
            // Force classic cross-lock pattern: W1 locks [10, 20], W2 locks [20, 10]
            w1.ids_to_update[0] = 10; w1.ids_to_update[1] = 20;
            w2.ids_to_update[0] = 20; w2.ids_to_update[1] = 10;
            t.myWriter[0] = w1;
            t.myWriter[1] = w2;

            ExecutorService es = Executors.newFixedThreadPool(2);
            es.execute(w1);
            es.execute(w2);
            es.shutdown();
            boolean finished = es.awaitTermination(10, TimeUnit.SECONDS);
            assertTrue(finished, "Deadlock test timed out under " + protocol);
            assertEquals(2, t.tasksFinished.get(), "Both writers must commit under " + protocol);
            assertTrue(w1.comitted.get() && w2.comitted.get(), "Both committed flags must be true");
            assertEquals(0, t.lockManager.getActiveLockCount(), "No locks may leak after completion");
            assertEquals(0, t.lockManager.getWfgEdgeCount(), "No WFG edges may remain after completion");
        } finally {
            LockingTable.ADDITIONAL_WRITE_COST = savedCost;
        }
    }

    // ------------------------------------------------------------------
    // 4. High-Contention Concurrent Integrity Stress Test
    // ------------------------------------------------------------------

    private static void testConcurrentStress(LockProtocol protocol, int tasks, int qpt, int tuples) throws Exception {
        testConcurrentStress(protocol, tasks, qpt, tuples, 1L, WaitStrategy.RANDOM_UNIFORM);
    }

    private static void testConcurrentStress(LockProtocol protocol, int tasks, int qpt, int tuples, long writeCostMs,
                                             WaitStrategy ws) throws Exception {
        Transaction.resetCounters();
        LockingTable.numTasks = tasks;
        LockingTable.numQueriesPerTask = qpt;
        long savedCost = LockingTable.ADDITIONAL_WRITE_COST;
        LockingTable.ADDITIONAL_WRITE_COST = writeCostMs;

        try {
            LockingTable t = new LockingTable(LockingTable.REPEATABLE_READ, protocol, ws, tuples, false);
            t.runReader = true;
            t.runWriter = true;
            t.maxRuntimeMs = 30_000;
            t.run();

            assertTrue(!t.deadlockObserved.get(), "Unexpected deadlock/timeout under " + protocol);
            assertEquals(tasks, t.tasksFinished.get(), "All writers must commit under " + protocol);
            assertEquals(0, t.lockManager.getActiveLockCount(), "No locks may leak under " + protocol);
            assertEquals(0, t.lockManager.getWfgNodeCount(), "No WFG nodes may remain under " + protocol);
            assertEquals(0, t.readerRef.totalUncommitted, "Zero dirty reads allowed in REPEATABLE_READ");
            assertEquals(0, t.readerRef.totalNonRepeatable, "Zero non-repeatable reads allowed in REPEATABLE_READ");
        } finally {
            LockingTable.ADDITIONAL_WRITE_COST = savedCost;
        }
    }
}

package adb_homework_4;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Directed Wait-For Graph (WFG) for Task 4 (Deadlock Resolution).
 *
 * Explicit design (matching Task 4 requirements):
 *  (a) Nodes: Active transactions (Transaction instances), keyed by their unique txId.
 *             Created/registered when a transaction enters the graph (or first waits/holds)
 *             and removed when the transaction commits or completes rollback.
 *  (b) Edges: Uni-directional directed edges (waiter -> holder) meaning
 *             "waiter is blocked waiting for a lock currently held by holder".
 *             Drawn when waiter must block on a conflicting lock held by holder.
 *             Removed when waiter acquires the lock, waiter is aborted/rolled back,
 *             or holder releases the lock / rolls back.
 *             We maintain reference counts per (waiter, holder) edge because a waiting
 *             transaction might depend on the same holder on multiple tuples (or only
 *             remove edges tied to a specific wait entry). Here each waiter blocks on at
 *             most ONE lock request at a time, so outgoing edges are simply replaced/cleared
 *             per waiter! Incoming edges from other waiters are tracked via reverse adjacency
 *             Wait-For edges.
 *  (c) Cycle detection: Event-driven incremental DFS starting from the newly blocked waiter.
 *             Since the graph is kept acyclic before adding each new wait edge, any new cycle
 *             MUST pass through the waiter node.
 *
 * Thread safety: Callers (LockManager) synchronize access under the lock-manager mutex.
 *                Can also be used standalone in single-threaded unit tests.
 */
public class WaitForGraph {

    /** Active transaction nodes keyed by txId. */
    private final Map<Integer, Transaction> nodes = new HashMap<>();

    /** Directed edges: waiterId -> set of holderIds it is currently waiting on. */
    private final Map<Integer, Set<Integer>> outgoing = new HashMap<>();

    /** Reverse adjacency for O(deg) cleanup on node/holder removal: holderId -> set of waiterIds. */
    private final Map<Integer, Set<Integer>> incoming = new HashMap<>();

    /** Register a transaction node (idempotent). */
    public void addNode(Transaction tx) {
        nodes.putIfAbsent(tx.getTxId(), tx);
        outgoing.putIfAbsent(tx.getTxId(), new HashSet<>());
        incoming.putIfAbsent(tx.getTxId(), new HashSet<>());
    }

    /**
     * Add a directed edge: waiter -> holder (waiter waits for holder).
     * Self-loops are ignored (a transaction never deadlocks with itself).
     */
    public void addEdge(Transaction waiter, Transaction holder) {
        if (waiter == null || holder == null || waiter.getTxId() == holder.getTxId()) {
            return;
        }
        addNode(waiter);
        addNode(holder);
        outgoing.get(waiter.getTxId()).add(holder.getTxId());
        incoming.get(holder.getTxId()).add(waiter.getTxId());
    }

    /** Remove a single directed edge: waiter -> holder. */
    public void removeEdge(int waiterId, int holderId) {
        Set<Integer> outs = outgoing.get(waiterId);
        if (outs != null) {
            outs.remove(holderId);
        }
        Set<Integer> ins = incoming.get(holderId);
        if (ins != null) {
            ins.remove(waiterId);
        }
    }

    /**
     * Remove all outgoing wait edges from the given waiter (called when the waiter
     * acquires the lock, is chosen as abort victim, or stops waiting).
     */
    public void clearOutgoingEdges(int waiterId) {
        Set<Integer> outs = outgoing.get(waiterId);
        if (outs == null || outs.isEmpty()) {
            return;
        }
        for (int holderId : outs) {
            Set<Integer> ins = incoming.get(holderId);
            if (ins != null) {
                ins.remove(waiterId);
            }
        }
        outs.clear();
    }

    /**
     * Remove all incoming edges pointing to the given holder (called when the holder
     * releases all locks or finishes rollback).
     */
    public void clearIncomingEdges(int holderId) {
        Set<Integer> ins = incoming.get(holderId);
        if (ins == null || ins.isEmpty()) {
            return;
        }
        for (int waiterId : ins) {
            Set<Integer> outs = outgoing.get(waiterId);
            if (outs != null) {
                outs.remove(holderId);
            }
        }
        ins.clear();
    }

    /** Completely remove a transaction node and all its incident edges (commit or finished rollback). */
    public void removeNode(int txId) {
        clearOutgoingEdges(txId);
        clearIncomingEdges(txId);
        outgoing.remove(txId);
        incoming.remove(txId);
        nodes.remove(txId);
    }

    /** Clear the entire graph. */
    public void clear() {
        nodes.clear();
        outgoing.clear();
        incoming.clear();
    }

    public int nodeCount() {
        return nodes.size();
    }

    public int edgeCount() {
        int total = 0;
        for (Set<Integer> s : outgoing.values()) {
            total += s.size();
        }
        return total;
    }

    public boolean hasEdge(int waiterId, int holderId) {
        Set<Integer> outs = outgoing.get(waiterId);
        return outs != null && outs.contains(holderId);
    }

    /**
     * Check whether a cycle is reachable starting from {@code startTxId} using iterative DFS
     * with 3-color marking (0 = unvisited/WHITE, 1 = on stack/GRAY, 2 = done/BLACK).
     *
     * @return the list of transactions forming the detected cycle, or {@code Collections.emptyList()} if acyclic.
     */
    public List<Transaction> findCycleFrom(int startTxId) {
        if (!outgoing.containsKey(startTxId) || outgoing.get(startTxId).isEmpty()) {
            return Collections.emptyList();
        }

        // 0/absent = WHITE (unvisited), 1 = GRAY (on current DFS path), 2 = BLACK (fully explored)
        Map<Integer, Integer> color = new HashMap<>();
        List<Integer> path = new ArrayList<>();
        Deque<int[]> stack = new ArrayDeque<>(); // [nodeId, phase: 0=enter, 1=exit]
        stack.push(new int[] { startTxId, 0 });

        while (!stack.isEmpty()) {
            int[] frame = stack.pop();
            int u = frame[0];
            if (frame[1] == 1) {
                color.put(u, 2); // BLACK
                path.remove(path.size() - 1);
                continue;
            }
            Integer c = color.get(u);
            if (c != null && c != 0) {
                continue;
            }
            color.put(u, 1); // GRAY
            path.add(u);
            stack.push(new int[] { u, 1 });

            Set<Integer> neighbors = outgoing.get(u);
            if (neighbors == null) {
                continue;
            }
            for (int v : neighbors) {
                Integer vc = color.get(v);
                if (vc == null || vc == 0) {
                    stack.push(new int[] { v, 0 });
                } else if (vc == 1) {
                    // Exact back-edge u -> v: cycle is path[indexOf(v) .. end]
                    int idx = path.indexOf(v);
                    if (idx >= 0) {
                        List<Transaction> cycle = new ArrayList<>(path.size() - idx);
                        for (int i = idx; i < path.size(); i++) {
                            Transaction tx = nodes.get(path.get(i));
                            if (tx != null) {
                                cycle.add(tx);
                            }
                        }
                        return cycle;
                    }
                }
            }
        }
        return Collections.emptyList();
    }

    /** Full-graph cycle scan (used by tests or optional background detector). */
    public List<Transaction> findAnyCycle() {
        for (int txId : new ArrayList<>(nodes.keySet())) {
            List<Transaction> cycle = findCycleFrom(txId);
            if (!cycle.isEmpty()) {
                return cycle;
            }
        }
        return Collections.emptyList();
    }
}

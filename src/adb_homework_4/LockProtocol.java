package adb_homework_4;

/**
 * Concurrency-control protocol used by LockingTable, Reader, and Writer.
 *
 * - STANDARD_2PL:     Original starter Semaphore-based locking (Task 1).
 * - WOUND_WAIT_OLD:   Task 2.1 - timestamp protocol favoring OLD transactions
 *                     (older wounds/aborts younger holder immediately; original ts preserved).
 * - WOUND_WAIT_YOUNG: Task 2.2 - timestamp protocol favoring YOUNG transactions
 *                     (younger wounds/aborts older holder immediately).
 * - ATOMIC_ACQUIRE:   Task 3 - atomic lock-acquisition phase (try-lock all, release all on conflict, sleep, retry).
 * - WAIT_FOR_GRAPH:   Task 4 - wait-for graph with incremental cycle detection, victim selection & starvation avoidance.
 */
public enum LockProtocol {
    STANDARD_2PL("Standard 2PL (Semaphores)"),
    WOUND_WAIT_OLD("Timestamp: Favor Old (Wound-Wait)"),
    WOUND_WAIT_YOUNG("Timestamp: Favor Young (Young-Wounds-Old)"),
    ATOMIC_ACQUIRE("Atomic Lock-Acquisition (Conservative 2PL)"),
    WAIT_FOR_GRAPH("Wait-For Graph (Deadlock Detection)");

    public final String displayName;

    LockProtocol(String displayName) {
        this.displayName = displayName;
    }

    public boolean usesLockManager() {
        return this != STANDARD_2PL;
    }
}

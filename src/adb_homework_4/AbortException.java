package adb_homework_4;

/**
 * Lightweight control-flow exception thrown inside a Transaction when it is aborted
 * by the concurrency-control protocol (Task 2 wound-wait / favor-young or Task 4 WFG victim).
 *
 * The owning transaction thread catches this exception, restores its before-images,
 * releases all held locks, clears its lock tracking structures, and retries.
 */
public class AbortException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public AbortException(String reason) {
        super(reason, null, true, false); // skip expensive stack trace capture
    }
}

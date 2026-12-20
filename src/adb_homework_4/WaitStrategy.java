package adb_homework_4;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Waiting/backoff strategies for Task 3 (Atomic Lock-Acquisition Phase).
 */
public enum WaitStrategy {
    FIXED_SHORT("Fixed 5 ms"),
    FIXED_LONG("Fixed 25 ms"),
    RANDOM_UNIFORM("Random [1, 20] ms"),
    LINEAR_BACKOFF("Linear (attempt * 2 ms, cap 100 ms)"),
    EXPONENTIAL_JITTER("Exponential w/ jitter (base 2 ms, cap 100 ms)");

    public final String displayName;

    WaitStrategy(String displayName) {
        this.displayName = displayName;
    }

    /** Compute the sleep duration in milliseconds for the given 0-based failure attempt. */
    public long computeSleepMs(int attempt) {
        switch (this) {
            case FIXED_SHORT:
                return 5L;
            case FIXED_LONG:
                return 25L;
            case RANDOM_UNIFORM:
                return ThreadLocalRandom.current().nextLong(1L, 21L);
            case LINEAR_BACKOFF:
                return Math.min(100L, Math.max(1L, (attempt + 1L) * 2L));
            case EXPONENTIAL_JITTER:
            default: {
                long cap = Math.min(100L, 2L << Math.min(attempt, 6));
                return ThreadLocalRandom.current().nextLong(1L, cap + 1L);
            }
        }
    }
}

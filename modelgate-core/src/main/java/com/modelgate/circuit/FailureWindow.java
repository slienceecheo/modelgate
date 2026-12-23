package com.modelgate.circuit;

import java.util.Arrays;
import java.util.function.LongSupplier;

/**
 * Failure rate over a sliding window, held in a fixed ring of time buckets.
 *
 * <p>A ring rather than a sorted set of timestamps: the window only ever needs counts, so memory is a constant
 * {@code bucketCount} ints per breaker no matter how much traffic flows through it. Buckets are cleared lazily
 * when a write arrives — there is no background sweep.
 *
 * <p>The clock is injected, which is what makes the window testable without sleeping.
 */
public final class FailureWindow {

    private final long windowMillis;
    private final int bucketCount;
    private final long bucketMillis;

    private final int[] requests;
    private final int[] failures;

    /** Which slice of time each bucket currently holds, in slice units; NO_EPOCH means the bucket is empty. */
    private final long[] bucketEpoch;

    private static final long NO_EPOCH = Long.MIN_VALUE;

    public FailureWindow(long windowMillis, int bucketCount, LongSupplier clock) {
        if (bucketCount <= 0 || windowMillis < bucketCount || windowMillis % bucketCount != 0) {
            throw new IllegalArgumentException(
                    "windowMillis must be a positive multiple of bucketCount: window=" + windowMillis
                            + ", buckets=" + bucketCount);
        }
        this.windowMillis = windowMillis;
        this.bucketCount = bucketCount;
        this.bucketMillis = windowMillis / bucketCount;
        this.requests = new int[bucketCount];
        this.failures = new int[bucketCount];
        this.bucketEpoch = new long[bucketCount];
        Arrays.fill(bucketEpoch, NO_EPOCH);
    }

    public synchronized void record(boolean failure, long nowMillis) {
        evictStale(nowMillis);
        long epoch = epochOf(nowMillis);
        int index = indexOf(epoch);
        if (bucketEpoch[index] != epoch) {
            requests[index] = 0;
            failures[index] = 0;
            bucketEpoch[index] = epoch;
        }
        requests[index]++;
        if (failure) {
            failures[index]++;
        }
    }

    public synchronized int requests(long nowMillis) {
        evictStale(nowMillis);
        return sum(requests);
    }

    public synchronized int failures(long nowMillis) {
        evictStale(nowMillis);
        return sum(failures);
    }

    public synchronized double failureRate(long nowMillis) {
        evictStale(nowMillis);
        int total = sum(requests);
        return total == 0 ? 0.0 : (double) sum(failures) / total;
    }

    public int bucketCount() {
        return bucketCount;
    }

    /** Drop everything recorded so far. Used when a half-open probe closes the breaker: the old window
     * describes a failure episode that is over. */
    public synchronized void reset() {
        Arrays.fill(requests, 0);
        Arrays.fill(failures, 0);
        Arrays.fill(bucketEpoch, NO_EPOCH);
    }

    /**
     * Clear buckets whose slice has fallen out of the window. Everything is compared in epoch units so the
     * window edge lands on a bucket boundary; a clock that jumps a year costs the same bounded loop as one
     * that jumps a single bucket.
     */
    private void evictStale(long nowMillis) {
        long nowEpoch = epochOf(nowMillis);
        long oldestAllowed = nowEpoch - bucketCount + 1;
        for (int i = 0; i < bucketCount; i++) {
            if (bucketEpoch[i] != NO_EPOCH && bucketEpoch[i] < oldestAllowed) {
                requests[i] = 0;
                failures[i] = 0;
                bucketEpoch[i] = NO_EPOCH;
            }
        }
    }

    private long epochOf(long nowMillis) {
        return Math.floorDiv(nowMillis, bucketMillis);
    }

    private int indexOf(long epoch) {
        return (int) Math.floorMod(epoch, bucketCount);
    }

    private static int sum(int[] values) {
        int total = 0;
        for (int value : values) {
            total += value;
        }
        return total;
    }
}

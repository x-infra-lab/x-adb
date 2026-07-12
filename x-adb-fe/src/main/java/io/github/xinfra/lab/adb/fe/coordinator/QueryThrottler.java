package io.github.xinfra.lab.adb.fe.coordinator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class QueryThrottler {

    private static final Logger LOG = LoggerFactory.getLogger(QueryThrottler.class);
    private static final long DEFAULT_TIMEOUT_MS = 30_000;

    private final Semaphore semaphore;
    private final int concurrencyLimit;
    private final AtomicInteger runningQueries = new AtomicInteger(0);
    private final AtomicInteger totalQueries = new AtomicInteger(0);
    private final AtomicInteger rejectedQueries = new AtomicInteger(0);

    public QueryThrottler(int concurrencyLimit) {
        this.concurrencyLimit = concurrencyLimit;
        this.semaphore = new Semaphore(concurrencyLimit);
    }

    public QueryThrottler(ResourceGroup group) {
        this(group.getConcurrencyLimit());
    }

    public boolean acquire() {
        return acquire(DEFAULT_TIMEOUT_MS);
    }

    public boolean acquire(long timeoutMs) {
        try {
            boolean acquired = semaphore.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS);
            if (acquired) {
                runningQueries.incrementAndGet();
                totalQueries.incrementAndGet();
            } else {
                rejectedQueries.incrementAndGet();
                LOG.warn("Query throttled: {} running queries (limit={})",
                        runningQueries.get(), concurrencyLimit);
            }
            return acquired;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public void release() {
        runningQueries.decrementAndGet();
        semaphore.release();
    }

    public int getRunningQueries() { return runningQueries.get(); }
    public int getConcurrencyLimit() { return concurrencyLimit; }
    public int getTotalQueries() { return totalQueries.get(); }
    public int getRejectedQueries() { return rejectedQueries.get(); }
}

package io.github.xinfra.lab.adb.be.execution.pipeline;

import java.util.concurrent.atomic.AtomicLong;

public class MemoryTracker {

    private final long memoryLimitBytes;
    private final AtomicLong usedBytes = new AtomicLong(0);

    public MemoryTracker(long memoryLimitBytes) {
        this.memoryLimitBytes = memoryLimitBytes;
    }

    public void allocate(long bytes) {
        long current = usedBytes.addAndGet(bytes);
        if (memoryLimitBytes > 0 && current > memoryLimitBytes) {
            usedBytes.addAndGet(-bytes);
            throw new MemoryExceededException(
                    "Memory limit exceeded: used=" + current + " limit=" + memoryLimitBytes);
        }
    }

    public void release(long bytes) {
        usedBytes.addAndGet(-bytes);
    }

    public long getUsedBytes() {
        return usedBytes.get();
    }

    public long getMemoryLimitBytes() {
        return memoryLimitBytes;
    }

    public boolean wouldExceed(long additionalBytes) {
        return memoryLimitBytes > 0 && usedBytes.get() + additionalBytes > memoryLimitBytes;
    }

    public static class MemoryExceededException extends RuntimeException {
        public MemoryExceededException(String message) {
            super(message);
        }
    }
}

package io.github.xinfra.lab.adb.be.execution.pipeline;

import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

public class MLFQTaskQueue {

    public static final int NUM_LEVELS = 3;
    public static final long[] LEVEL_CPU_QUOTA_NANOS = {
            200_000_000L,   // Level 0: 200ms
            800_000_000L,   // Level 1: 800ms
            3_200_000_000L  // Level 2: 3200ms
    };
    private static final long BOOST_INTERVAL_NANOS = 10_000_000_000L; // 10s

    @SuppressWarnings("unchecked")
    private final ConcurrentLinkedDeque<PipelineTask>[] levels = new ConcurrentLinkedDeque[NUM_LEVELS];
    private final AtomicLong lastBoostTime = new AtomicLong(System.nanoTime());

    public MLFQTaskQueue() {
        for (int i = 0; i < NUM_LEVELS; i++) {
            levels[i] = new ConcurrentLinkedDeque<>();
        }
    }

    public void offer(PipelineTask task) {
        int level = task.getCurrentLevel();
        if (level < 0) level = 0;
        if (level >= NUM_LEVELS) level = NUM_LEVELS - 1;
        levels[level].offerLast(task);
    }

    public PipelineTask take() {
        maybeBoost();
        for (int i = 0; i < NUM_LEVELS; i++) {
            PipelineTask task = levels[i].pollFirst();
            if (task != null) return task;
        }
        return null;
    }

    public PipelineTask steal() {
        for (int i = NUM_LEVELS - 1; i >= 0; i--) {
            PipelineTask task = levels[i].pollLast();
            if (task != null) return task;
        }
        return null;
    }

    public boolean isEmpty() {
        for (int i = 0; i < NUM_LEVELS; i++) {
            if (!levels[i].isEmpty()) return false;
        }
        return true;
    }

    public int size() {
        int total = 0;
        for (int i = 0; i < NUM_LEVELS; i++) {
            total += levels[i].size();
        }
        return total;
    }

    private void maybeBoost() {
        long now = System.nanoTime();
        long last = lastBoostTime.get();
        if (now - last > BOOST_INTERVAL_NANOS) {
            if (lastBoostTime.compareAndSet(last, now)) {
                for (int i = 1; i < NUM_LEVELS; i++) {
                    PipelineTask task;
                    while ((task = levels[i].pollFirst()) != null) {
                        task.resetLevel();
                        levels[0].offerLast(task);
                    }
                }
            }
        }
    }
}

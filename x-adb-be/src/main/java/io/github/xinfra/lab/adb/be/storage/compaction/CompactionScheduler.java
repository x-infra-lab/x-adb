package io.github.xinfra.lab.adb.be.storage.compaction;

import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class CompactionScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(CompactionScheduler.class);

    private static final long SCHEDULE_INTERVAL_SEC = 10;
    private static final int MAX_CONCURRENT_COMPACTIONS = 4;
    private static final int CUMULATIVE_TO_BASE_RATIO = 9;

    private final TabletManager tabletManager;
    private final CompactionManager compactionManager;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService compactionPool;
    private final AtomicInteger activeCompactions = new AtomicInteger(0);
    private final AtomicLong roundCounter = new AtomicLong(0);

    public CompactionScheduler(TabletManager tabletManager) {
        this.tabletManager = tabletManager;
        this.compactionManager = new CompactionManager(tabletManager);
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "compaction-scheduler");
            t.setDaemon(true);
            return t;
        });
        this.compactionPool = Executors.newFixedThreadPool(MAX_CONCURRENT_COMPACTIONS, r -> {
            Thread t = new Thread(r, "compaction-worker");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::schedule,
                SCHEDULE_INTERVAL_SEC, SCHEDULE_INTERVAL_SEC, TimeUnit.SECONDS);
        LOG.info("Compaction scheduler started");
    }

    public void stop() {
        scheduler.shutdown();
        compactionPool.shutdown();
        try {
            compactionPool.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            compactionPool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void schedule() {
        try {
            Set<Long> tabletIds = tabletManager.getTabletIds();
            if (tabletIds.isEmpty()) return;

            List<TabletScore> scores = new ArrayList<>();
            for (long tabletId : tabletIds) {
                int score = compactionManager.computeCompactionScore(tabletId);
                if (score >= CompactionManager.CUMULATIVE_MIN_ROWSETS) {
                    scores.add(new TabletScore(tabletId, score));
                }
            }

            scores.sort(Comparator.comparingInt(TabletScore::getScore).reversed());

            for (TabletScore ts : scores) {
                if (activeCompactions.get() >= MAX_CONCURRENT_COMPACTIONS) break;

                long round = roundCounter.getAndIncrement();
                boolean doBase = (round % (CUMULATIVE_TO_BASE_RATIO + 1) == CUMULATIVE_TO_BASE_RATIO);

                activeCompactions.incrementAndGet();
                long tabletId = ts.getTabletId();
                compactionPool.submit(() -> {
                    try {
                        if (doBase) {
                            if (!compactionManager.doBaseCompaction(tabletId)) {
                                compactionManager.doCumulativeCompaction(tabletId);
                            }
                        } else {
                            compactionManager.doCumulativeCompaction(tabletId);
                        }
                    } catch (Exception e) {
                        LOG.error("Compaction task failed for tablet {}", tabletId, e);
                    } finally {
                        activeCompactions.decrementAndGet();
                    }
                });
            }
        } catch (Exception e) {
            LOG.error("Compaction scheduling failed", e);
        }
    }

    public CompactionManager getCompactionManager() {
        return compactionManager;
    }

    private static class TabletScore {
        private final long tabletId;
        private final int score;

        TabletScore(long tabletId, int score) {
            this.tabletId = tabletId;
            this.score = score;
        }

        long getTabletId() { return tabletId; }
        int getScore() { return score; }
    }
}

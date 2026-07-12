package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.common.schema.TableSchema;

public class FragmentContext {

    private static final long DEFAULT_MEMORY_LIMIT = 256 * 1024 * 1024L; // 256MB

    private final String queryId;
    private final int fragmentId;
    private final TableSchema schema;
    private final long timeoutMs;
    private final MemoryTracker memoryTracker;
    private volatile SpillManager spillManager;

    public FragmentContext(String queryId, int fragmentId, TableSchema schema, long timeoutMs) {
        this(queryId, fragmentId, schema, timeoutMs, DEFAULT_MEMORY_LIMIT);
    }

    public FragmentContext(String queryId, int fragmentId, TableSchema schema,
                           long timeoutMs, long memoryLimitBytes) {
        this.queryId = queryId;
        this.fragmentId = fragmentId;
        this.schema = schema;
        this.timeoutMs = timeoutMs;
        this.memoryTracker = new MemoryTracker(memoryLimitBytes);
    }

    public String getQueryId() { return queryId; }
    public int getFragmentId() { return fragmentId; }
    public TableSchema getSchema() { return schema; }
    public long getTimeoutMs() { return timeoutMs; }
    public MemoryTracker getMemoryTracker() { return memoryTracker; }

    public SpillManager getSpillManager() { return spillManager; }
    public void setSpillManager(SpillManager spillManager) { this.spillManager = spillManager; }

    public SpillManager getOrCreateSpillManager(String storageRoot) {
        if (spillManager == null) {
            synchronized (this) {
                if (spillManager == null) {
                    spillManager = new SpillManager(storageRoot, queryId);
                }
            }
        }
        return spillManager;
    }

    public void cleanup() {
        if (spillManager != null) {
            spillManager.cleanup();
        }
    }
}

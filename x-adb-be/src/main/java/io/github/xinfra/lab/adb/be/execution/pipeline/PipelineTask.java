package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PipelineTask {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineTask.class);

    private static final int MAX_BATCHES_PER_SLICE = 50;
    private static final long MAX_SLICE_NANOS = 100_000_000L; // 100ms

    public enum State {
        PENDING, RUNNABLE, RUNNING, FINISHED, FAILED
    }

    public enum ExecutionResult {
        YIELD, FINISHED, FAILED
    }

    private final Pipeline pipeline;
    private volatile State state;
    private long cpuTimeNanos;
    private int processedBatches;
    private Throwable error;
    private volatile int currentLevel;
    private long levelCpuTimeNanos;
    private boolean sourceExhausted;
    private boolean sinkFinished;

    public PipelineTask(Pipeline pipeline) {
        this.pipeline = pipeline;
        this.state = State.PENDING;
        this.currentLevel = 0;
        this.levelCpuTimeNanos = 0;
    }

    public ExecutionResult executeSlice() {
        state = State.RUNNING;
        long sliceStart = System.nanoTime();

        try {
            SourceOperator source = pipeline.getSource();
            int batchesThisSlice = 0;

            while (batchesThisSlice < MAX_BATCHES_PER_SLICE) {
                long elapsed = System.nanoTime() - sliceStart;
                if (elapsed > MAX_SLICE_NANOS && batchesThisSlice > 0) {
                    break;
                }

                if (!source.hasNext()) {
                    if (source.isBlocked()) {
                        break;
                    }
                    sourceExhausted = true;
                    break;
                }

                ColumnBatch batch = source.getNext();
                if (batch == null) {
                    sourceExhausted = true;
                    break;
                }

                for (Operator op : pipeline.getOperators()) {
                    batch = op.process(batch);
                    if (batch == null || batch.getRowCount() == 0) break;
                }

                if (batch != null && batch.getRowCount() > 0) {
                    pipeline.getSink().consume(batch);
                }
                processedBatches++;
                batchesThisSlice++;
            }

            long sliceCpu = System.nanoTime() - sliceStart;
            cpuTimeNanos += sliceCpu;
            levelCpuTimeNanos += sliceCpu;

            if (sourceExhausted && !sinkFinished) {
                pipeline.getSink().finishSink();
                sinkFinished = true;
                state = State.FINISHED;
                return ExecutionResult.FINISHED;
            }

            if (!sourceExhausted) {
                state = State.RUNNABLE;
                return ExecutionResult.YIELD;
            }

            state = State.FINISHED;
            return ExecutionResult.FINISHED;
        } catch (Exception e) {
            long sliceCpu = System.nanoTime() - sliceStart;
            cpuTimeNanos += sliceCpu;
            levelCpuTimeNanos += sliceCpu;
            LOG.error("Pipeline {} execution failed", pipeline.getPipelineId(), e);
            error = e;
            state = State.FAILED;
            return ExecutionResult.FAILED;
        }
    }

    public void execute() {
        state = State.RUNNING;
        long startNanos = System.nanoTime();

        try {
            SourceOperator source = pipeline.getSource();
            while (source.hasNext()) {
                ColumnBatch batch = source.getNext();
                if (batch == null) break;

                for (Operator op : pipeline.getOperators()) {
                    batch = op.process(batch);
                    if (batch == null || batch.getRowCount() == 0) break;
                }

                if (batch != null && batch.getRowCount() > 0) {
                    pipeline.getSink().consume(batch);
                }
                processedBatches++;
            }

            pipeline.getSink().finishSink();
            state = State.FINISHED;
        } catch (Exception e) {
            LOG.error("Pipeline {} execution failed", pipeline.getPipelineId(), e);
            error = e;
            state = State.FAILED;
            throw new RuntimeException("Pipeline execution failed: " + e.getMessage(), e);
        } finally {
            cpuTimeNanos += System.nanoTime() - startNanos;
        }
    }

    public boolean shouldDemote() {
        if (currentLevel >= MLFQTaskQueue.NUM_LEVELS - 1) return false;
        return levelCpuTimeNanos >= MLFQTaskQueue.LEVEL_CPU_QUOTA_NANOS[currentLevel];
    }

    public void demote() {
        if (currentLevel < MLFQTaskQueue.NUM_LEVELS - 1) {
            currentLevel++;
            levelCpuTimeNanos = 0;
        }
    }

    public void resetLevel() {
        currentLevel = 0;
        levelCpuTimeNanos = 0;
    }

    public boolean areDependenciesMet(java.util.Map<Integer, PipelineTask> allTasks) {
        for (Pipeline dep : pipeline.getDependencies()) {
            PipelineTask depTask = allTasks.get(dep.getPipelineId());
            if (depTask == null || depTask.getState() != State.FINISHED) {
                return false;
            }
        }
        return true;
    }

    public Pipeline getPipeline() { return pipeline; }
    public State getState() { return state; }
    public void setState(State state) { this.state = state; }
    public long getCpuTimeNanos() { return cpuTimeNanos; }
    public int getProcessedBatches() { return processedBatches; }
    public Throwable getError() { return error; }
    public int getCurrentLevel() { return currentLevel; }
}

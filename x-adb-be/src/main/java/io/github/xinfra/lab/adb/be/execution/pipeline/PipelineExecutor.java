package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.be.execution.pipeline.operator.ResultCollector;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

public class PipelineExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineExecutor.class);

    private final int threadCount;
    private final WorkerThread[] workers;
    private volatile boolean shutdown;

    public PipelineExecutor(int threadCount) {
        this.threadCount = threadCount;
        this.workers = new WorkerThread[threadCount];
        for (int i = 0; i < threadCount; i++) {
            workers[i] = new WorkerThread(i);
            workers[i].setDaemon(true);
            workers[i].start();
        }
    }

    public List<ColumnBatch> executeFragment(List<Pipeline> pipelines) {
        if (pipelines.isEmpty()) return new ArrayList<>();

        FragmentExecution execution = new FragmentExecution(pipelines);
        int workerIdx = ThreadLocalRandom.current().nextInt(threadCount);

        for (PipelineTask task : execution.getReadyTasks()) {
            task.setState(PipelineTask.State.RUNNABLE);
            workers[workerIdx % threadCount].submit(task);
            workerIdx++;
        }

        try {
            boolean done = execution.awaitCompletion(300, TimeUnit.SECONDS);
            if (!done) {
                throw new RuntimeException("Pipeline execution timed out after 300s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Pipeline execution interrupted", e);
        }

        Throwable error = execution.getError();
        if (error != null) {
            cleanupPipelines(pipelines);
            throw new RuntimeException("Pipeline execution failed: " + error.getMessage(), error);
        }

        cleanupPipelines(pipelines);

        ResultCollector collector = execution.getResultCollector();
        if (collector != null) {
            return new ArrayList<>(collector.getResults());
        }
        return new ArrayList<>();
    }

    private void cleanupPipelines(List<Pipeline> pipelines) {
        for (Pipeline p : pipelines) {
            p.close();
        }
    }

    public void shutdown() {
        shutdown = true;
        for (WorkerThread w : workers) {
            w.interrupt();
        }
        for (WorkerThread w : workers) {
            try {
                w.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public int getThreadCount() { return threadCount; }

    private class WorkerThread extends Thread {
        private final int id;
        private final MLFQTaskQueue queue;

        WorkerThread(int id) {
            super("pipeline-worker-" + id);
            this.id = id;
            this.queue = new MLFQTaskQueue();
        }

        void submit(PipelineTask task) {
            queue.offer(task);
        }

        @Override
        public void run() {
            while (!shutdown) {
                PipelineTask task = queue.take();

                if (task == null) {
                    task = trySteal();
                }

                if (task == null) {
                    LockSupport.parkNanos(1_000_000L);
                    if (shutdown) break;
                    continue;
                }

                PipelineTask.ExecutionResult result = task.executeSlice();

                FragmentExecution execution = task.getPipeline().getFragmentExecution();
                if (execution == null) continue;

                switch (result) {
                    case YIELD:
                        if (task.shouldDemote()) {
                            task.demote();
                        }
                        queue.offer(task);
                        break;
                    case FINISHED:
                        execution.onPipelineFinished(task, this);
                        break;
                    case FAILED:
                        execution.onPipelineFailed(task);
                        break;
                }
            }
        }

        private PipelineTask trySteal() {
            if (threadCount <= 1) return null;
            int start = ThreadLocalRandom.current().nextInt(threadCount);
            for (int i = 0; i < threadCount; i++) {
                int idx = (start + i) % threadCount;
                if (idx == id) continue;
                PipelineTask stolen = workers[idx].queue.steal();
                if (stolen != null) return stolen;
            }
            return null;
        }
    }

    static class FragmentExecution {
        private final Map<Integer, PipelineTask> taskMap = new ConcurrentHashMap<>();
        private final Map<Integer, Set<Integer>> blockedBy = new ConcurrentHashMap<>();
        private final CountDownLatch completionLatch = new CountDownLatch(1);
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final AtomicBoolean completed = new AtomicBoolean(false);
        private ResultCollector resultCollector;
        private int totalPipelines;
        private final AtomicBoolean allFinished = new AtomicBoolean(false);
        private int finishedCount;

        FragmentExecution(List<Pipeline> pipelines) {
            this.totalPipelines = pipelines.size();
            this.finishedCount = 0;

            for (Pipeline p : pipelines) {
                PipelineTask task = new PipelineTask(p);
                taskMap.put(p.getPipelineId(), task);
                p.setFragmentExecution(this);

                if (p.getSink() instanceof ResultCollector) {
                    resultCollector = (ResultCollector) p.getSink();
                }

                Set<Integer> deps = new HashSet<>();
                for (Pipeline dep : p.getDependencies()) {
                    deps.add(dep.getPipelineId());
                }
                blockedBy.put(p.getPipelineId(), deps);
            }
        }

        List<PipelineTask> getReadyTasks() {
            List<PipelineTask> ready = new ArrayList<>();
            for (Map.Entry<Integer, Set<Integer>> entry : blockedBy.entrySet()) {
                if (entry.getValue().isEmpty()) {
                    PipelineTask task = taskMap.get(entry.getKey());
                    if (task != null) ready.add(task);
                }
            }
            return ready;
        }

        synchronized void onPipelineFinished(PipelineTask task, WorkerThread worker) {
            int finishedId = task.getPipeline().getPipelineId();
            finishedCount++;

            for (Map.Entry<Integer, Set<Integer>> entry : blockedBy.entrySet()) {
                entry.getValue().remove(finishedId);
                if (entry.getValue().isEmpty()) {
                    PipelineTask blocked = taskMap.get(entry.getKey());
                    if (blocked != null && blocked.getState() == PipelineTask.State.PENDING) {
                        blocked.setState(PipelineTask.State.RUNNABLE);
                        worker.submit(blocked);
                    }
                }
            }

            if (finishedCount >= totalPipelines) {
                completed.set(true);
                completionLatch.countDown();
            }
        }

        void onPipelineFailed(PipelineTask task) {
            error.set(task.getError());
            completed.set(true);
            completionLatch.countDown();
        }

        boolean awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
            return completionLatch.await(timeout, unit);
        }

        Throwable getError() { return error.get(); }
        ResultCollector getResultCollector() { return resultCollector; }
    }
}

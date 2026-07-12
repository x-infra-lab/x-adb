package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ExchangeBuffer {

    private static final Logger LOG = LoggerFactory.getLogger(ExchangeBuffer.class);

    private static final int DEFAULT_CAPACITY = 64;

    private final ConcurrentHashMap<String, BufferEntry> buffers = new ConcurrentHashMap<>();

    public void registerReceiver(String queryId, int fragmentId, int expectedSenders) {
        String key = bufferKey(queryId, fragmentId);
        buffers.put(key, new BufferEntry(DEFAULT_CAPACITY, expectedSenders));
        LOG.debug("Registered exchange receiver: queryId={}, fragmentId={}, expectedSenders={}",
                queryId, fragmentId, expectedSenders);
    }

    public void addBatch(String queryId, int fragmentId, int senderId, ColumnBatch batch) {
        String key = bufferKey(queryId, fragmentId);
        BufferEntry entry = buffers.get(key);
        if (entry == null) {
            throw new RuntimeException("No receiver registered for " + key);
        }
        try {
            if (!entry.queue.offer(batch, 60, TimeUnit.SECONDS)) {
                throw new RuntimeException("Exchange buffer full, timeout waiting for consumer: " + key);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while adding batch to exchange buffer", e);
        }
    }

    public void signalEos(String queryId, int fragmentId, int senderId) {
        String key = bufferKey(queryId, fragmentId);
        BufferEntry entry = buffers.get(key);
        if (entry == null) return;
        int remaining = entry.remainingSenders.decrementAndGet();
        LOG.debug("EOS from sender {} for {}, remaining senders: {}", senderId, key, remaining);
    }

    public ColumnBatch poll(String queryId, int fragmentId, long timeoutMs) {
        String key = bufferKey(queryId, fragmentId);
        BufferEntry entry = buffers.get(key);
        if (entry == null) return null;
        try {
            return entry.queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    public boolean isFinished(String queryId, int fragmentId) {
        String key = bufferKey(queryId, fragmentId);
        BufferEntry entry = buffers.get(key);
        if (entry == null) return true;
        return entry.remainingSenders.get() <= 0 && entry.queue.isEmpty();
    }

    public void removeBuffer(String queryId, int fragmentId) {
        String key = bufferKey(queryId, fragmentId);
        buffers.remove(key);
    }

    public void removeAllForQuery(String queryId) {
        buffers.keySet().removeIf(k -> k.startsWith(queryId + ":"));
    }

    public void finishAllForQuery(String queryId) {
        for (Map.Entry<String, BufferEntry> entry : buffers.entrySet()) {
            if (entry.getKey().startsWith(queryId + ":")) {
                entry.getValue().remainingSenders.set(0);
            }
        }
    }

    private String bufferKey(String queryId, int fragmentId) {
        return queryId + ":" + fragmentId;
    }

    private static class BufferEntry {
        final BlockingQueue<ColumnBatch> queue;
        final AtomicInteger remainingSenders;

        BufferEntry(int capacity, int expectedSenders) {
            this.queue = new LinkedBlockingQueue<>(capacity);
            this.remainingSenders = new AtomicInteger(expectedSenders);
        }
    }
}

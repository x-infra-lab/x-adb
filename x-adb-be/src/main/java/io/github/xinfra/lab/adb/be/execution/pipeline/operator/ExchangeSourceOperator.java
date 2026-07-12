package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.ExchangeBuffer;
import io.github.xinfra.lab.adb.be.execution.pipeline.SourceOperator;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ExchangeSourceOperator implements SourceOperator {

    private static final Logger LOG = LoggerFactory.getLogger(ExchangeSourceOperator.class);

    private static final long POLL_TIMEOUT_MS = 10;

    private final ExchangeBuffer exchangeBuffer;
    private final String queryId;
    private final int fragmentId;
    private ColumnBatch pending;
    private boolean finished;
    private boolean blocked;

    public ExchangeSourceOperator(ExchangeBuffer exchangeBuffer,
                                  String queryId, int fragmentId) {
        this.exchangeBuffer = exchangeBuffer;
        this.queryId = queryId;
        this.fragmentId = fragmentId;
    }

    @Override
    public boolean hasNext() {
        if (finished) return false;
        if (pending != null) { blocked = false; return true; }

        if (exchangeBuffer.isFinished(queryId, fragmentId)) {
            pending = exchangeBuffer.poll(queryId, fragmentId, 0);
            if (pending == null) { finished = true; blocked = false; return false; }
            blocked = false;
            return true;
        }

        pending = exchangeBuffer.poll(queryId, fragmentId, POLL_TIMEOUT_MS);
        if (pending != null) { blocked = false; return true; }

        blocked = true;
        return false;
    }

    @Override
    public boolean isBlocked() { return blocked; }

    @Override
    public ColumnBatch getNext() {
        if (!hasNext()) return null;
        ColumnBatch result = pending;
        pending = null;
        return result;
    }

    @Override
    public void close() {
        exchangeBuffer.removeBuffer(queryId, fragmentId);
    }
}

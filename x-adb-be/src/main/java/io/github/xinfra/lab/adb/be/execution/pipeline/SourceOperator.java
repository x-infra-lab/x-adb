package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.common.type.ColumnBatch;

public interface SourceOperator extends AutoCloseable {

    boolean hasNext();

    ColumnBatch getNext();

    @Override
    void close();

    default boolean isBlocked() { return false; }
}

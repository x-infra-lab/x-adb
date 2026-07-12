package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.common.type.ColumnBatch;

import java.util.List;

public interface SinkOperator extends AutoCloseable {

    void consume(ColumnBatch batch);

    void finishSink();

    @Override
    void close();
}

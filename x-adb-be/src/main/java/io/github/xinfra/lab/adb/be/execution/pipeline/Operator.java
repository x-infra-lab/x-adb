package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.common.type.ColumnBatch;

public interface Operator extends AutoCloseable {

    ColumnBatch process(ColumnBatch input);

    @Override
    void close();
}

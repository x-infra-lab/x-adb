package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.SinkOperator;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ResultCollector implements SinkOperator {

    private final List<ColumnBatch> results = new ArrayList<>();
    private volatile boolean finished;

    @Override
    public void consume(ColumnBatch batch) {
        if (batch != null && batch.getRowCount() > 0) {
            results.add(batch);
        }
    }

    @Override
    public void finishSink() {
        finished = true;
    }

    @Override
    public void close() {
    }

    public List<ColumnBatch> getResults() {
        return Collections.unmodifiableList(results);
    }

    public boolean isFinished() {
        return finished;
    }
}

package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.SourceOperator;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;

import java.util.List;

public class ConcatSourceOperator implements SourceOperator {

    private final List<SourceOperator> sources;
    private int currentIndex;

    public ConcatSourceOperator(List<SourceOperator> sources) {
        this.sources = sources;
        this.currentIndex = 0;
    }

    @Override
    public boolean hasNext() {
        while (currentIndex < sources.size()) {
            if (sources.get(currentIndex).hasNext()) return true;
            currentIndex++;
        }
        return false;
    }

    @Override
    public ColumnBatch getNext() {
        if (!hasNext()) return null;
        return sources.get(currentIndex).getNext();
    }

    @Override
    public void close() {
        for (SourceOperator source : sources) {
            source.close();
        }
    }
}

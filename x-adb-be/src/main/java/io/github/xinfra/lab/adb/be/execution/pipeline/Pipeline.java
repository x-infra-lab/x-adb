package io.github.xinfra.lab.adb.be.execution.pipeline;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Pipeline {

    private final int pipelineId;
    private final SourceOperator source;
    private final List<Operator> operators;
    private final SinkOperator sink;
    private final List<Pipeline> dependencies;
    private volatile PipelineExecutor.FragmentExecution fragmentExecution;

    public Pipeline(int pipelineId, SourceOperator source, List<Operator> operators, SinkOperator sink) {
        this.pipelineId = pipelineId;
        this.source = source;
        this.operators = operators != null ? operators : Collections.emptyList();
        this.sink = sink;
        this.dependencies = new ArrayList<>();
    }

    public void addDependency(Pipeline dependency) {
        dependencies.add(dependency);
    }

    public int getPipelineId() { return pipelineId; }
    public SourceOperator getSource() { return source; }
    public List<Operator> getOperators() { return operators; }
    public SinkOperator getSink() { return sink; }
    public List<Pipeline> getDependencies() { return Collections.unmodifiableList(dependencies); }

    public PipelineExecutor.FragmentExecution getFragmentExecution() { return fragmentExecution; }
    public void setFragmentExecution(PipelineExecutor.FragmentExecution execution) { this.fragmentExecution = execution; }

    public void close() {
        try { source.close(); } catch (Exception ignored) {}
        for (Operator op : operators) {
            try { op.close(); } catch (Exception ignored) {}
        }
        try { sink.close(); } catch (Exception ignored) {}
    }
}

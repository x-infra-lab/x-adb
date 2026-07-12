package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.fe.planner.PlanNode;

public interface OptimizerRule {

    PlanNode apply(PlanNode root);
}

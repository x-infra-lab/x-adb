package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class LogicalOptimizer {

    private static final Logger LOG = LoggerFactory.getLogger(LogicalOptimizer.class);

    private final List<OptimizerRule> rules;

    public LogicalOptimizer() {
        this.rules = Arrays.asList(
                new ConstantFolding(),
                new PredicatePushdown(),
                new ColumnPruning()
        );
    }

    public LogicalOptimizer(Catalog catalog) {
        CostModel costModel = new CostModel(catalog);
        this.rules = new ArrayList<>();
        rules.add(new MaterializedViewRule(catalog));
        rules.add(new ConstantFolding());
        rules.add(new PredicatePushdown());
        rules.add(new ColumnPruning());
        rules.add(new JoinReorderRule(costModel));
        rules.add(new ColocateJoinRule(catalog));
        rules.add(new JoinTypeSelector(costModel));
        rules.add(new LateMaterializationRule());
    }

    public PlanNode optimize(PlanNode plan) {
        PlanNode optimized = plan;
        for (OptimizerRule rule : rules) {
            optimized = rule.apply(optimized);
            LOG.debug("After {}: {}", rule.getClass().getSimpleName(),
                    optimized.explain(0));
        }
        return optimized;
    }
}

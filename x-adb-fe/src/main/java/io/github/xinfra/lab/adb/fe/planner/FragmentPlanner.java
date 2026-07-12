package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class FragmentPlanner {

    private static final Logger LOG = LoggerFactory.getLogger(FragmentPlanner.class);

    private final Catalog catalog;
    private int nextFragmentId;

    public FragmentPlanner(Catalog catalog) {
        this.catalog = catalog;
        this.nextFragmentId = 0;
    }

    public FragmentPlan plan(PlanNode root) {
        ScanNode scanNode = findScanNode(root);
        if (scanNode == null) {
            return null;
        }

        boolean hasAgg = findAggNode(root) != null;

        if (!hasAgg) {
            return planSimpleScan(root, scanNode);
        }

        return planDistributedAgg(root, scanNode);
    }

    private FragmentPlan planSimpleScan(PlanNode root, ScanNode scanNode) {
        Fragment scanFragment = new Fragment(nextFragmentId++, Fragment.FragmentType.SCAN, root);
        assignInstances(scanFragment, scanNode);
        List<Fragment> fragments = new ArrayList<>();
        fragments.add(scanFragment);
        return new FragmentPlan(fragments, scanFragment);
    }

    private FragmentPlan planDistributedAgg(PlanNode root, ScanNode scanNode) {
        Fragment scanFragment = new Fragment(nextFragmentId++, Fragment.FragmentType.SCAN, scanNode);
        assignInstances(scanFragment, scanNode);

        Fragment rootFragment = new Fragment(nextFragmentId++, Fragment.FragmentType.ROOT, root);
        rootFragment.setChildFragment(scanFragment);

        Backend rootBe = chooseRootBackend(scanFragment);
        if (rootBe != null) {
            rootFragment.addInstance(new FragmentInstance(0, rootBe.getHost(), rootBe.getPort()));
        }

        List<Fragment> fragments = new ArrayList<>();
        fragments.add(scanFragment);
        fragments.add(rootFragment);
        return new FragmentPlan(fragments, rootFragment);
    }

    private void assignInstances(Fragment fragment, ScanNode scanNode) {
        Table table;
        try {
            table = catalog.getDatabase(scanNode.getDatabaseName()).getTable(scanNode.getTableName());
        } catch (Exception e) {
            throw new RuntimeException(e.getMessage(), e);
        }

        Map<Long, FragmentInstance> beToInstance = new HashMap<>();
        int instanceIdCounter = 0;

        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                Replica replica = tablet.selectReadReplica(catalog::getBackend);
                if (replica == null) continue;

                Backend backend = catalog.getBackend(replica.getBackendId());
                if (backend == null) continue;

                FragmentInstance instance = beToInstance.computeIfAbsent(
                        backend.getId(),
                        id -> {
                            FragmentInstance fi = new FragmentInstance(
                                    beToInstance.size(), backend.getHost(), backend.getPort());
                            fragment.addInstance(fi);
                            return fi;
                        });

                instance.addScanRange(tablet.getTabletId(), partition.getVisibleVersion());
            }
        }
    }

    private Backend chooseRootBackend(Fragment scanFragment) {
        if (scanFragment.getInstances().isEmpty()) return null;
        FragmentInstance first = scanFragment.getInstances().get(0);
        for (Backend be : catalog.getAliveBackends()) {
            if (be.getHost().equals(first.getBackendHost())
                    && be.getPort() == first.getBackendPort()) {
                return be;
            }
        }
        return catalog.getAliveBackends().iterator().next();
    }

    private ScanNode findScanNode(PlanNode node) {
        if (node instanceof ScanNode) return (ScanNode) node;
        for (int i = 0; i < node.getChildCount(); i++) {
            ScanNode found = findScanNode(node.getChild(i));
            if (found != null) return found;
        }
        return null;
    }

    private AggregateNode findAggNode(PlanNode node) {
        if (node instanceof AggregateNode) return (AggregateNode) node;
        for (int i = 0; i < node.getChildCount(); i++) {
            AggregateNode found = findAggNode(node.getChild(i));
            if (found != null) return found;
        }
        return null;
    }

    public static class FragmentPlan {
        private final List<Fragment> fragments;
        private final Fragment rootFragment;

        public FragmentPlan(List<Fragment> fragments, Fragment rootFragment) {
            this.fragments = fragments;
            this.rootFragment = rootFragment;
        }

        public List<Fragment> getFragments() { return fragments; }
        public Fragment getRootFragment() { return rootFragment; }
    }
}

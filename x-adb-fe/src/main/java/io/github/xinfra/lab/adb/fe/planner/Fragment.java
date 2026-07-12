package io.github.xinfra.lab.adb.fe.planner;

import java.util.ArrayList;
import java.util.List;

public class Fragment {

    public enum FragmentType {
        ROOT,
        SCAN
    }

    private final int fragmentId;
    private final FragmentType type;
    private final PlanNode planRoot;
    private final List<FragmentInstance> instances = new ArrayList<>();
    private Fragment childFragment;

    public Fragment(int fragmentId, FragmentType type, PlanNode planRoot) {
        this.fragmentId = fragmentId;
        this.type = type;
        this.planRoot = planRoot;
    }

    public int getFragmentId() { return fragmentId; }
    public FragmentType getType() { return type; }
    public PlanNode getPlanRoot() { return planRoot; }
    public List<FragmentInstance> getInstances() { return instances; }

    public void addInstance(FragmentInstance instance) {
        instances.add(instance);
    }

    public Fragment getChildFragment() { return childFragment; }
    public void setChildFragment(Fragment childFragment) { this.childFragment = childFragment; }
}

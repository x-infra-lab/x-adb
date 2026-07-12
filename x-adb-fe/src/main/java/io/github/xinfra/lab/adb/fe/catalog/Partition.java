package io.github.xinfra.lab.adb.fe.catalog;

import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Partition {

    private final long partitionId;
    private final String name;
    private final List<Tablet> tablets;
    private volatile long visibleVersion;
    private final Expr upperBound;

    public Partition(long partitionId, String name) {
        this(partitionId, name, null);
    }

    public Partition(long partitionId, String name, Expr upperBound) {
        this.partitionId = partitionId;
        this.name = name;
        this.tablets = new ArrayList<>();
        this.visibleVersion = 0;
        this.upperBound = upperBound;
    }

    public long getPartitionId() { return partitionId; }
    public String getName() { return name; }
    public Expr getUpperBound() { return upperBound; }
    public boolean isMaxValue() { return upperBound == null; }

    @SuppressWarnings("unchecked")
    public boolean containsValue(Comparable value) {
        if (isMaxValue()) return true;
        if (value == null) return false;
        if (upperBound instanceof LiteralExpr) {
            String boundStr = ((LiteralExpr) upperBound).getValue();
            if (boundStr == null) return true;
            if (value instanceof Number) {
                try {
                    long boundVal = Long.parseLong(boundStr);
                    long val = ((Number) value).longValue();
                    return val < boundVal;
                } catch (NumberFormatException e) {
                    return value.toString().compareTo(boundStr) < 0;
                }
            }
            return value.toString().compareTo(boundStr) < 0;
        }
        return true;
    }

    public List<Tablet> getTablets() {
        return Collections.unmodifiableList(tablets);
    }

    public void addTablet(Tablet tablet) {
        tablets.add(tablet);
    }

    public long getVisibleVersion() { return visibleVersion; }
    public void setVisibleVersion(long version) { this.visibleVersion = version; }
}

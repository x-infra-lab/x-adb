package io.github.xinfra.lab.adb.fe.planner;

import java.util.ArrayList;
import java.util.List;

public class FragmentInstance {

    private final int instanceId;
    private final String backendHost;
    private final int backendPort;
    private final List<TabletScanRange> scanRanges = new ArrayList<>();

    public FragmentInstance(int instanceId, String backendHost, int backendPort) {
        this.instanceId = instanceId;
        this.backendHost = backendHost;
        this.backendPort = backendPort;
    }

    public int getInstanceId() { return instanceId; }
    public String getBackendHost() { return backendHost; }
    public int getBackendPort() { return backendPort; }
    public List<TabletScanRange> getScanRanges() { return scanRanges; }

    public void addScanRange(long tabletId, long version) {
        scanRanges.add(new TabletScanRange(tabletId, version));
    }

    public static class TabletScanRange {
        private final long tabletId;
        private final long version;

        public TabletScanRange(long tabletId, long version) {
            this.tabletId = tabletId;
            this.version = version;
        }

        public long getTabletId() { return tabletId; }
        public long getVersion() { return version; }
    }
}

package io.github.xinfra.lab.adb.fe.catalog;

import java.util.concurrent.atomic.AtomicLong;

public class Backend {

    private final long id;
    private final String host;
    private final int port;
    private volatile boolean alive;
    private final AtomicLong lastHeartbeat;
    private volatile long usedCapacityBytes;
    private volatile long totalCapacityBytes;

    public Backend(long id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
        this.alive = true;
        this.lastHeartbeat = new AtomicLong(System.currentTimeMillis());
    }

    public long getId() { return id; }
    public String getHost() { return host; }
    public int getPort() { return port; }

    public boolean isAlive() { return alive; }
    public void setAlive(boolean alive) { this.alive = alive; }

    public void updateHeartbeat() {
        lastHeartbeat.set(System.currentTimeMillis());
    }

    public long getLastHeartbeat() {
        return lastHeartbeat.get();
    }

    public long getUsedCapacityBytes() { return usedCapacityBytes; }
    public void setUsedCapacityBytes(long usedCapacityBytes) { this.usedCapacityBytes = usedCapacityBytes; }

    public long getTotalCapacityBytes() { return totalCapacityBytes; }
    public void setTotalCapacityBytes(long totalCapacityBytes) { this.totalCapacityBytes = totalCapacityBytes; }

    public double getDiskUsagePercent() {
        if (totalCapacityBytes <= 0) return 0.0;
        return (double) usedCapacityBytes / totalCapacityBytes * 100.0;
    }

    public String getAddress() {
        return host + ":" + port;
    }

    @Override
    public String toString() {
        return "Backend{id=" + id + ", addr=" + getAddress() + ", alive=" + alive + "}";
    }
}

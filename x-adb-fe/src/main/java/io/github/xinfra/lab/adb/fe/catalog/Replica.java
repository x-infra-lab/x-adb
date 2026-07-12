package io.github.xinfra.lab.adb.fe.catalog;

public class Replica {

    public enum State {
        NORMAL, CLONE, DECOMMISSION
    }

    private final long replicaId;
    private final long backendId;
    private volatile State state;
    private volatile long version;
    private volatile long lastFailedVersion = -1;
    private volatile long lastSuccessVersion = -1;
    private volatile long dataSize;
    private volatile long rowCount;

    public Replica(long replicaId, long backendId) {
        this.replicaId = replicaId;
        this.backendId = backendId;
        this.state = State.NORMAL;
        this.version = 0;
    }

    public long getReplicaId() { return replicaId; }
    public long getBackendId() { return backendId; }

    public State getState() { return state; }
    public void setState(State state) { this.state = state; }

    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }

    public long getLastFailedVersion() { return lastFailedVersion; }
    public void setLastFailedVersion(long lastFailedVersion) { this.lastFailedVersion = lastFailedVersion; }

    public long getLastSuccessVersion() { return lastSuccessVersion; }
    public void setLastSuccessVersion(long lastSuccessVersion) { this.lastSuccessVersion = lastSuccessVersion; }

    public long getDataSize() { return dataSize; }
    public void setDataSize(long dataSize) { this.dataSize = dataSize; }

    public long getRowCount() { return rowCount; }
    public void setRowCount(long rowCount) { this.rowCount = rowCount; }

    public boolean isHealthy() {
        return state == State.NORMAL && lastFailedVersion < 0;
    }
}

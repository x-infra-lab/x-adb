package io.github.xinfra.lab.adb.be.storage.tablet;

public class Rowset {

    public enum State {
        COMMITTED, VISIBLE, REPLACED
    }

    private final long rowsetId;
    private final long txnId;
    private final String filePath;
    private final long numRows;
    private volatile State state;
    private volatile long startVersion;
    private volatile long endVersion;
    private volatile long fileSize;

    public Rowset(long rowsetId, long txnId, String filePath, long numRows) {
        this.rowsetId = rowsetId;
        this.txnId = txnId;
        this.filePath = filePath;
        this.numRows = numRows;
        this.state = State.COMMITTED;
        this.startVersion = -1;
        this.endVersion = -1;
        this.fileSize = 0;
    }

    public Rowset(long rowsetId, long txnId, String filePath, long numRows,
                  long startVersion, long endVersion) {
        this.rowsetId = rowsetId;
        this.txnId = txnId;
        this.filePath = filePath;
        this.numRows = numRows;
        this.state = State.COMMITTED;
        this.startVersion = startVersion;
        this.endVersion = endVersion;
        this.fileSize = 0;
    }

    public long getRowsetId() { return rowsetId; }
    public long getTxnId() { return txnId; }
    public String getFilePath() { return filePath; }
    public long getNumRows() { return numRows; }

    public State getState() { return state; }
    public void setState(State state) { this.state = state; }

    public long getVersion() { return endVersion; }
    public void setVersion(long version) {
        if (this.startVersion < 0) {
            this.startVersion = version;
        }
        this.endVersion = version;
    }

    public long getStartVersion() { return startVersion; }
    public void setStartVersion(long startVersion) { this.startVersion = startVersion; }

    public long getEndVersion() { return endVersion; }
    public void setEndVersion(long endVersion) { this.endVersion = endVersion; }

    public boolean isSingleVersion() { return startVersion == endVersion; }

    public long getFileSize() { return fileSize; }
    public void setFileSize(long fileSize) { this.fileSize = fileSize; }
}

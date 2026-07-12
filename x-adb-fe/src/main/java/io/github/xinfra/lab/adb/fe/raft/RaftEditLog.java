package io.github.xinfra.lab.adb.fe.raft;

import io.github.xinfra.lab.adb.fe.editlog.EditLog;
import io.github.xinfra.lab.adb.fe.editlog.EditLogOpType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class RaftEditLog extends EditLog {

    private static final Logger LOG = LoggerFactory.getLogger(RaftEditLog.class);

    private final FERaftService raftService;

    public RaftEditLog(String logDir, FERaftService raftService) {
        super(logDir);
        this.raftService = raftService;
    }

    @Override
    public synchronized void logEdit(EditLogOpType opType, byte[] data) throws IOException {
        if (raftService.isLeader()) {
            try {
                boolean success = raftService.applyEditLog(opType, data);
                if (!success) {
                    throw new IOException("Raft apply failed for op: " + opType);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Raft apply interrupted", e);
            }
        } else {
            super.logEdit(opType, data);
        }
    }
}

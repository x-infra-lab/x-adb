package io.github.xinfra.lab.adb.fe.raft;

import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.RaftGroupService;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.Task;
import com.alipay.sofa.jraft.option.NodeOptions;
import io.github.xinfra.lab.adb.fe.editlog.EditLogEntry;
import io.github.xinfra.lab.adb.fe.editlog.EditLogOpType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.ByteBuffer;

public class FERaftService {

    private static final Logger LOG = LoggerFactory.getLogger(FERaftService.class);
    private static final String RAFT_GROUP_ID = "x-adb-fe";

    private final String raftDataDir;
    private final String selfAddress;
    private final String peerAddresses;
    private final CatalogStateMachine stateMachine;
    private RaftGroupService raftGroupService;
    private Node node;

    public FERaftService(String raftDataDir, String selfAddress, String peerAddresses,
                         CatalogStateMachine stateMachine) {
        this.raftDataDir = raftDataDir;
        this.selfAddress = selfAddress;
        this.peerAddresses = peerAddresses;
        this.stateMachine = stateMachine;
    }

    public void start() throws Exception {
        new File(raftDataDir).mkdirs();

        NodeOptions nodeOptions = new NodeOptions();
        nodeOptions.setElectionTimeoutMs(3000);
        nodeOptions.setSnapshotIntervalSecs(600);
        nodeOptions.setLogUri(raftDataDir + File.separator + "log");
        nodeOptions.setRaftMetaUri(raftDataDir + File.separator + "meta");
        nodeOptions.setSnapshotUri(raftDataDir + File.separator + "snapshot");
        nodeOptions.setFsm(stateMachine);

        Configuration conf = new Configuration();
        if (!conf.parse(peerAddresses)) {
            throw new IllegalArgumentException("Invalid raft peers: " + peerAddresses);
        }
        nodeOptions.setInitialConf(conf);

        PeerId selfPeer = new PeerId();
        if (!selfPeer.parse(selfAddress)) {
            throw new IllegalArgumentException("Invalid self address: " + selfAddress);
        }

        raftGroupService = new RaftGroupService(RAFT_GROUP_ID, selfPeer, nodeOptions);
        node = raftGroupService.start();

        LOG.info("Raft service started: self={}, peers={}", selfAddress, peerAddresses);
    }

    public void shutdown() {
        if (raftGroupService != null) {
            raftGroupService.shutdown();
        }
        LOG.info("Raft service shutdown");
    }

    public boolean isLeader() {
        return node != null && node.isLeader();
    }

    public PeerId getLeaderId() {
        return node != null ? node.getLeaderId() : null;
    }

    public String getLeaderAddress() {
        PeerId leader = getLeaderId();
        if (leader == null) return null;
        return leader.getEndpoint().toString();
    }

    public boolean applyEditLog(EditLogOpType opType, byte[] data) throws InterruptedException {
        if (!isLeader()) return false;

        EditLogEntry entry = new EditLogEntry(0, opType, data, System.currentTimeMillis());
        byte[] serialized = entry.toBytes();

        RaftApplyClosure closure = new RaftApplyClosure();
        Task task = new Task();
        task.setData(ByteBuffer.wrap(serialized));
        task.setDone(closure);
        node.apply(task);
        closure.await();

        if (!closure.isOk()) {
            LOG.error("Raft apply failed: {}", closure.getStatus());
            return false;
        }
        return true;
    }

    public Node getNode() { return node; }
}

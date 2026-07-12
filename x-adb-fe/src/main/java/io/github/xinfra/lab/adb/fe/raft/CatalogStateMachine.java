package io.github.xinfra.lab.adb.fe.raft;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Iterator;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.core.StateMachineAdapter;
import com.alipay.sofa.jraft.error.RaftError;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotWriter;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.editlog.EditLogEntry;
import io.github.xinfra.lab.adb.fe.editlog.EditLogSerializer;
import io.github.xinfra.lab.adb.fe.persistence.ImageSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicLong;

public class CatalogStateMachine extends StateMachineAdapter {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogStateMachine.class);
    private static final String SNAPSHOT_FILE = "catalog_snapshot";

    private final Catalog catalog;
    private final AtomicLong lastAppliedIndex = new AtomicLong(0);
    private volatile Runnable onLeaderStartCallback;
    private volatile Runnable onLeaderStopCallback;

    public CatalogStateMachine(Catalog catalog) {
        this.catalog = catalog;
    }

    public void setOnLeaderStartCallback(Runnable callback) {
        this.onLeaderStartCallback = callback;
    }

    public void setOnLeaderStopCallback(Runnable callback) {
        this.onLeaderStopCallback = callback;
    }

    @Override
    public void onApply(Iterator iter) {
        while (iter.hasNext()) {
            ByteBuffer data = iter.getData();
            if (data != null) {
                try {
                    byte[] bytes = new byte[data.remaining()];
                    data.get(bytes);
                    EditLogEntry entry = EditLogEntry.fromBytes(bytes);
                    EditLogSerializer.replayEditLog(entry, catalog);
                } catch (Exception e) {
                    LOG.error("Failed to apply raft log at index {}", iter.getIndex(), e);
                }
            }

            RaftApplyClosure closure = null;
            if (iter.done() != null) {
                closure = (RaftApplyClosure) iter.done();
            }

            lastAppliedIndex.set(iter.getIndex());

            if (closure != null) {
                closure.run(Status.OK());
            }

            iter.next();
        }
    }

    @Override
    public void onSnapshotSave(SnapshotWriter writer, Closure done) {
        try {
            long logId = lastAppliedIndex.get();
            byte[] imageData = ImageSerializer.serialize(catalog, logId);
            String savePath = writer.getPath() + File.separator + SNAPSHOT_FILE;
            try (FileOutputStream fos = new FileOutputStream(savePath)) {
                fos.write(imageData);
                fos.getFD().sync();
            }
            if (writer.addFile(SNAPSHOT_FILE)) {
                done.run(Status.OK());
            } else {
                done.run(new Status(RaftError.EIO, "Failed to add snapshot file"));
            }
        } catch (Exception e) {
            LOG.error("Snapshot save failed", e);
            done.run(new Status(RaftError.EIO, e.getMessage()));
        }
    }

    @Override
    public boolean onSnapshotLoad(SnapshotReader reader) {
        try {
            String loadPath = reader.getPath() + File.separator + SNAPSHOT_FILE;
            File snapshotFile = new File(loadPath);
            if (!snapshotFile.exists()) {
                LOG.warn("Snapshot file not found: {}", loadPath);
                return true;
            }
            byte[] imageData = Files.readAllBytes(snapshotFile.toPath());
            ImageSerializer.deserialize(imageData, catalog);
            long logId = ImageSerializer.getLogId(imageData);
            lastAppliedIndex.set(logId);
            LOG.info("Snapshot loaded, logId={}", logId);
            return true;
        } catch (Exception e) {
            LOG.error("Snapshot load failed", e);
            return false;
        }
    }

    @Override
    public void onLeaderStart(long term) {
        LOG.info("This node became LEADER, term={}", term);
        if (onLeaderStartCallback != null) {
            onLeaderStartCallback.run();
        }
    }

    @Override
    public void onLeaderStop(Status status) {
        LOG.info("This node stepped down from LEADER: {}", status);
        if (onLeaderStopCallback != null) {
            onLeaderStopCallback.run();
        }
    }

    public long getLastAppliedIndex() {
        return lastAppliedIndex.get();
    }
}

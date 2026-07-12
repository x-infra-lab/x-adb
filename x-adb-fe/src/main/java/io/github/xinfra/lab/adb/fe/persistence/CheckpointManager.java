package io.github.xinfra.lab.adb.fe.persistence;

import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.editlog.EditLog;
import io.github.xinfra.lab.adb.fe.editlog.EditLogEntry;
import io.github.xinfra.lab.adb.fe.editlog.EditLogSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class CheckpointManager {

    private static final Logger LOG = LoggerFactory.getLogger(CheckpointManager.class);

    private static final int CHECKPOINT_LOG_THRESHOLD = 50_000;
    private static final String IMAGE_PREFIX = "image.";
    private static final long CHECK_INTERVAL_SEC = 60;

    private final String metaDir;
    private final Catalog catalog;
    private final EditLog editLog;
    private long lastCheckpointLogId = -1;
    private ScheduledExecutorService scheduler;

    public CheckpointManager(String metaDir, Catalog catalog, EditLog editLog) {
        this.metaDir = metaDir;
        this.catalog = catalog;
        this.editLog = editLog;
        new File(getImageDir()).mkdirs();
    }

    public void recover() throws Exception {
        File imageFile = findLatestImage();
        long replayAfterLogId = -1;

        if (imageFile != null) {
            LOG.info("Loading image: {}", imageFile.getName());
            byte[] imageData = Files.readAllBytes(imageFile.toPath());
            ImageSerializer.deserialize(imageData, catalog);
            replayAfterLogId = ImageSerializer.getLogId(imageData);
            lastCheckpointLogId = replayAfterLogId;
            LOG.info("Image loaded, logId={}", replayAfterLogId);
        }

        List<EditLogEntry> entries = editLog.readEntries(replayAfterLogId);
        if (!entries.isEmpty()) {
            LOG.info("Replaying {} edit log entries after logId={}", entries.size(), replayAfterLogId);
            for (EditLogEntry entry : entries) {
                EditLogSerializer.replayEditLog(entry, catalog);
            }
            long maxLogId = entries.get(entries.size() - 1).getLogId();
            LOG.info("Edit log replay complete, latest logId={}", maxLogId);
        }
    }

    public void startPeriodicCheckpoint() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "checkpoint");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::checkAndDoCheckpoint,
                CHECK_INTERVAL_SEC, CHECK_INTERVAL_SEC, TimeUnit.SECONDS);
    }

    public void stop() {
        if (scheduler != null) {
            scheduler.shutdown();
        }
    }

    private void checkAndDoCheckpoint() {
        try {
            long currentLogId = editLog.getNextLogId() - 1;
            if (currentLogId - lastCheckpointLogId >= CHECKPOINT_LOG_THRESHOLD) {
                doCheckpoint();
            }
        } catch (Exception e) {
            LOG.error("Checkpoint check failed", e);
        }
    }

    public void doCheckpoint() throws IOException {
        long logId = editLog.getNextLogId() - 1;
        if (logId < 0) return;

        byte[] imageData = ImageSerializer.serialize(catalog, logId);

        String imageDir = getImageDir();
        File tmpFile = new File(imageDir, IMAGE_PREFIX + "ckpt");
        try (FileOutputStream fos = new FileOutputStream(tmpFile)) {
            fos.write(imageData);
            fos.getFD().sync();
        }

        File targetFile = new File(imageDir, IMAGE_PREFIX + logId);
        if (!tmpFile.renameTo(targetFile)) {
            throw new IOException("Failed to rename checkpoint file");
        }

        lastCheckpointLogId = logId;
        editLog.deleteLogsBefore(logId);
        cleanOldImages(logId);

        LOG.info("Checkpoint created: image.{}", logId);
    }

    private File findLatestImage() {
        File imageDir = new File(getImageDir());
        File[] files = imageDir.listFiles((d, name) ->
                name.startsWith(IMAGE_PREFIX) && !name.endsWith("ckpt"));
        if (files == null || files.length == 0) return null;

        Arrays.sort(files, Comparator.comparingLong(f -> parseImageLogId((File) f)).reversed());
        return files[0];
    }

    private void cleanOldImages(long currentLogId) {
        File imageDir = new File(getImageDir());
        File[] files = imageDir.listFiles((d, name) ->
                name.startsWith(IMAGE_PREFIX) && !name.endsWith("ckpt"));
        if (files == null) return;

        for (File f : files) {
            long imgLogId = parseImageLogId(f);
            if (imgLogId < currentLogId) {
                if (f.delete()) {
                    LOG.info("Cleaned old image: {}", f.getName());
                }
            }
        }
    }

    private long parseImageLogId(File file) {
        String name = file.getName();
        String suffix = name.substring(IMAGE_PREFIX.length());
        try {
            return Long.parseLong(suffix);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private String getImageDir() {
        return metaDir + File.separator + "image";
    }
}

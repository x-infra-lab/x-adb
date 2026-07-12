package io.github.xinfra.lab.adb.fe.editlog;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class EditLog {

    private static final Logger LOG = LoggerFactory.getLogger(EditLog.class);

    private static final String FILE_PREFIX = "editlog.";
    private static final int MAX_ENTRIES_PER_FILE = 100_000;

    private final String logDir;
    private final AtomicLong nextLogId;
    private DataOutputStream currentWriter;
    private long currentFileStartLogId;
    private int entriesInCurrentFile;

    public EditLog(String logDir) {
        this.logDir = logDir;
        this.nextLogId = new AtomicLong(0);
        new File(logDir).mkdirs();
    }

    public EditLog(String logDir, long startLogId) {
        this.logDir = logDir;
        this.nextLogId = new AtomicLong(startLogId);
        new File(logDir).mkdirs();
    }

    public synchronized void logEdit(EditLogOpType opType, byte[] data) throws IOException {
        long logId = nextLogId.getAndIncrement();
        EditLogEntry entry = new EditLogEntry(logId, opType, data, System.currentTimeMillis());

        ensureWriter(logId);
        entry.writeTo(currentWriter);
        currentWriter.flush();
        entriesInCurrentFile++;

        if (entriesInCurrentFile >= MAX_ENTRIES_PER_FILE) {
            closeWriter();
        }
    }

    public long getNextLogId() {
        return nextLogId.get();
    }

    public List<EditLogEntry> readEntries(long afterLogId) throws IOException {
        List<EditLogEntry> entries = new ArrayList<>();
        File dir = new File(logDir);
        File[] files = dir.listFiles((d, name) -> name.startsWith(FILE_PREFIX));
        if (files == null || files.length == 0) return entries;

        Arrays.sort(files, Comparator.comparingLong(this::parseStartLogId));

        for (File file : files) {
            long fileStartId = parseStartLogId(file);
            try (DataInputStream in = new DataInputStream(
                    new BufferedInputStream(new FileInputStream(file)))) {
                while (true) {
                    try {
                        EditLogEntry entry = EditLogEntry.readFrom(in);
                        if (entry.getLogId() > afterLogId) {
                            entries.add(entry);
                        }
                    } catch (EOFException e) {
                        break;
                    }
                }
            } catch (IOException e) {
                LOG.warn("Error reading edit log file {}: {}", file.getName(), e.getMessage());
                break;
            }
        }

        return entries;
    }

    public void deleteLogsBefore(long logId) {
        File dir = new File(logDir);
        File[] files = dir.listFiles((d, name) -> name.startsWith(FILE_PREFIX));
        if (files == null) return;

        for (File file : files) {
            long fileStartId = parseStartLogId(file);
            if (fileStartId + MAX_ENTRIES_PER_FILE <= logId) {
                if (file.delete()) {
                    LOG.info("Deleted old edit log: {}", file.getName());
                }
            }
        }
    }

    public synchronized void close() throws IOException {
        closeWriter();
    }

    private void ensureWriter(long logId) throws IOException {
        if (currentWriter == null) {
            currentFileStartLogId = logId;
            entriesInCurrentFile = 0;
            File file = new File(logDir, FILE_PREFIX + logId);
            currentWriter = new DataOutputStream(new FileOutputStream(file, true));
        }
    }

    private void closeWriter() throws IOException {
        if (currentWriter != null) {
            currentWriter.close();
            currentWriter = null;
        }
    }

    private long parseStartLogId(File file) {
        String name = file.getName();
        String suffix = name.substring(FILE_PREFIX.length());
        try {
            return Long.parseLong(suffix);
        } catch (NumberFormatException e) {
            return Long.MAX_VALUE;
        }
    }

    public String getLogDir() { return logDir; }
}

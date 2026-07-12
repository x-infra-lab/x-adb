package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataReader;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataWriter;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class SpillManager {

    private static final Logger LOG = LoggerFactory.getLogger(SpillManager.class);

    private final String spillDir;
    private final AtomicInteger fileCounter = new AtomicInteger(0);

    public SpillManager(String storageRoot, String queryId) {
        this.spillDir = storageRoot + File.separator + "spill" + File.separator + "query_" + queryId;
        new File(spillDir).mkdirs();
    }

    public String createSpillFile(String prefix) {
        return spillDir + File.separator + prefix + "_" + fileCounter.incrementAndGet() + ".parquet";
    }

    public long spillBatches(String filePath, TableSchema schema, List<ColumnBatch> batches) throws IOException {
        return ParquetDataWriter.write(filePath, schema, batches);
    }

    public List<ColumnBatch> readSpillFile(String filePath, TableSchema schema) throws IOException {
        List<String> columns = new java.util.ArrayList<>();
        for (int i = 0; i < schema.getColumnCount(); i++) {
            columns.add(schema.getColumn(i).getName());
        }
        return ParquetDataReader.read(filePath, schema, columns, null, 0);
    }

    public void cleanup() {
        File dir = new File(spillDir);
        if (dir.exists()) {
            deleteRecursive(dir);
        }
    }

    private void deleteRecursive(File file) {
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursive(child);
                }
            }
        }
        if (!file.delete()) {
            LOG.warn("Failed to delete spill file: {}", file.getAbsolutePath());
        }
    }

    public String getSpillDir() {
        return spillDir;
    }
}

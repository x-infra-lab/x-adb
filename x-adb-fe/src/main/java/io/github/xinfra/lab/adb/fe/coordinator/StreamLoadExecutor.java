package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.DistributionInfo;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.grpc.BeClient;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class StreamLoadExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(StreamLoadExecutor.class);

    private static final int BATCH_SIZE = 4096;

    private final Catalog catalog;
    private final BeClient beClient;

    public StreamLoadExecutor(Catalog catalog, BeClient beClient) {
        this.catalog = catalog;
        this.beClient = beClient;
    }

    public QueryResult execute(String currentDb, ParsedStatement.LoadDataStatement stmt) {
        try {
            String dbName = stmt.getDatabaseName();
            if (dbName == null) dbName = currentDb;
            if (dbName == null) return QueryResult.error("No database selected");

            Database db = catalog.getDatabase(dbName);
            Table table = db.getTable(stmt.getTableName());
            if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

            TableSchema schema = table.getSchema();
            List<String> loadColumns = stmt.getColumns();
            if (loadColumns == null) {
                loadColumns = new ArrayList<>();
                for (int i = 0; i < schema.getColumnCount(); i++) {
                    loadColumns.add(schema.getColumn(i).getName());
                }
            }

            DistributionInfo distInfo = table.getDistributionInfo();
            int[] distColIndices = new int[distInfo.getDistributionColumns().size()];
            for (int i = 0; i < distInfo.getDistributionColumns().size(); i++) {
                String distCol = distInfo.getDistributionColumns().get(i);
                distColIndices[i] = indexOf(loadColumns, distCol);
                if (distColIndices[i] < 0) {
                    return QueryResult.error("Distribution column not in load columns: " + distCol);
                }
            }

            if (table.getPartitions().isEmpty()) return QueryResult.error("No partitions for table: " + table.getName());

            int buckets = distInfo.getBuckets();
            int partColIdx = -1;
            if (table.isRangePartitioned()) {
                partColIdx = indexOf(loadColumns, table.getPartitionColumn());
            }

            long txnId = catalog.nextId();
            String delimiter = stmt.getColumnDelimiter();

            long totalLoaded = 0;
            int lineNum = 0;

            try (BufferedReader reader = new BufferedReader(new FileReader(stmt.getFilePath()))) {
                List<String[]> batchRows = new ArrayList<>();
                String line;

                while ((line = reader.readLine()) != null) {
                    lineNum++;
                    if (line.trim().isEmpty()) continue;

                    String[] fields = line.split(escapeRegex(delimiter), -1);
                    batchRows.add(fields);

                    if (batchRows.size() >= BATCH_SIZE) {
                        totalLoaded += flushBatch(batchRows, loadColumns, schema,
                                distColIndices, buckets, table, txnId, partColIdx);
                        batchRows.clear();
                    }
                }

                if (!batchRows.isEmpty()) {
                    totalLoaded += flushBatch(batchRows, loadColumns, schema,
                            distColIndices, buckets, table, txnId, partColIdx);
                }
            } catch (IOException e) {
                return QueryResult.error("Failed to read file: " + stmt.getFilePath() + " - " + e.getMessage());
            } catch (Exception e) {
                return QueryResult.error("Error at line " + lineNum + ": " + e.getMessage());
            }

            publishVersionAllReplicas(table, txnId);

            return QueryResult.ok("Loaded " + totalLoaded + " rows from " + stmt.getFilePath());
        } catch (Exception e) {
            LOG.error("Stream load failed", e);
            return QueryResult.error(e.getMessage());
        }
    }

    private long flushBatch(List<String[]> rows, List<String> loadColumns,
                             TableSchema schema, int[] distColIndices,
                             int buckets, Table table, long txnId, int partColIdx) {
        Map<Long, Map<Integer, List<String[]>>> partitionBucketRows = new HashMap<>();
        for (String[] row : rows) {
            Partition targetPartition;
            if (partColIdx >= 0 && partColIdx < row.length && table.isRangePartitioned()) {
                Comparable partValue = parseComparable(row[partColIdx].trim());
                targetPartition = table.findPartitionForValue(partValue);
                if (targetPartition == null) {
                    LOG.warn("No partition found for value: {}", row[partColIdx]);
                    continue;
                }
            } else {
                targetPartition = table.getPartitions().get(0);
            }
            int bucket = computeBucket(row, distColIndices, buckets);
            partitionBucketRows
                    .computeIfAbsent(targetPartition.getPartitionId(), k -> new HashMap<>())
                    .computeIfAbsent(bucket, k -> new ArrayList<>())
                    .add(row);
        }

        long loaded = 0;
        for (Partition partition : table.getPartitions()) {
            Map<Integer, List<String[]>> bucketRows = partitionBucketRows.get(partition.getPartitionId());
            if (bucketRows == null) continue;

            List<Tablet> tablets = partition.getTablets();
            for (Map.Entry<Integer, List<String[]>> entry : bucketRows.entrySet()) {
                int bucket = entry.getKey();
                List<String[]> bucketData = entry.getValue();

                Tablet tablet = tablets.get(bucket % tablets.size());
                ColumnBatch batch = buildBatch(bucketData, loadColumns, schema);

                int quorum = tablet.getReplicas().size() / 2 + 1;
                int successCount = 0;

                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend == null || !backend.isAlive()) continue;
                    try {
                        beClient.ingestTablet(backend.getHost(), backend.getPort(),
                                tablet.getTabletId(), txnId, batch);
                        successCount++;
                    } catch (Exception e) {
                        LOG.warn("Ingest to replica {} on backend {} failed: {}",
                                replica.getReplicaId(), backend, e.getMessage());
                    }
                }

                if (successCount >= quorum) {
                    loaded += bucketData.size();
                } else {
                    LOG.warn("Failed to write quorum for tablet {} (success={}, quorum={})",
                            tablet.getTabletId(), successCount, quorum);
                }
            }
        }
        return loaded;
    }

    private Comparable parseComparable(String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            try {
                return Double.parseDouble(value);
            } catch (NumberFormatException e2) {
                return value;
            }
        }
    }

    private ColumnBatch buildBatch(List<String[]> rows, List<String> loadColumns, TableSchema schema) {
        int rowCount = rows.size();
        int colCount = schema.getColumnCount();
        ColumnVector[] columns = new ColumnVector[colCount];

        for (int c = 0; c < colCount; c++) {
            columns[c] = VectorFactory.create(schema.getColumn(c).getDataType(), rowCount);
        }

        for (String[] row : rows) {
            for (int c = 0; c < colCount; c++) {
                String colName = schema.getColumn(c).getName();
                int srcIdx = indexOf(loadColumns, colName);
                DataType type = schema.getColumn(c).getDataType();

                if (srcIdx < 0 || srcIdx >= row.length) {
                    columns[c].appendNull();
                    continue;
                }

                String value = row[srcIdx].trim();
                if (value.isEmpty() || "\\N".equals(value) || "NULL".equalsIgnoreCase(value)) {
                    columns[c].appendNull();
                } else {
                    appendTypedValue(columns[c], type, value);
                }
            }
        }

        return new ColumnBatch(schema, columns, rowCount);
    }

    private void appendTypedValue(ColumnVector vec, DataType type, String value) {
        switch (type) {
            case BOOLEAN:
                vec.appendBoolean("1".equals(value) || "true".equalsIgnoreCase(value));
                break;
            case INT:
            case DATE:
                vec.appendInt(Integer.parseInt(value));
                break;
            case BIGINT:
            case TIMESTAMP:
                vec.appendLong(Long.parseLong(value));
                break;
            case FLOAT:
                vec.appendFloat(Float.parseFloat(value));
                break;
            case DOUBLE:
                vec.appendDouble(Double.parseDouble(value));
                break;
            case VARCHAR:
                vec.appendString(value);
                break;
            default:
                vec.appendString(value);
        }
    }

    private int computeBucket(String[] row, int[] distColIndices, int buckets) {
        int hash = 0;
        for (int idx : distColIndices) {
            String value = idx < row.length ? row[idx] : "";
            hash = 31 * hash + Objects.hashCode(value);
        }
        return Math.abs(hash) % buckets;
    }

    private void publishVersionAllReplicas(Table table, long txnId) {
        for (Partition partition : table.getPartitions()) {
            long newVersion = partition.getVisibleVersion() + 1;
            for (Tablet tablet : partition.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend == null || !backend.isAlive()) continue;
                    try {
                        beClient.publishVersion(backend.getHost(), backend.getPort(),
                                tablet.getTabletId(), txnId, newVersion);
                        replica.setVersion(newVersion);
                        replica.setLastSuccessVersion(newVersion);
                    } catch (Exception e) {
                        LOG.warn("PublishVersion to replica {} failed: {}",
                                replica.getReplicaId(), e.getMessage());
                        replica.setLastFailedVersion(newVersion);
                    }
                }
            }
            partition.setVisibleVersion(newVersion);
        }
    }

    private int indexOf(List<String> list, String target) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i).equalsIgnoreCase(target)) return i;
        }
        return -1;
    }

    private String escapeRegex(String delimiter) {
        return java.util.regex.Pattern.quote(delimiter);
    }
}

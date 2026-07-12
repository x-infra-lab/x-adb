package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;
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
import io.github.xinfra.lab.adb.fe.catalog.MaterializedView;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.grpc.BeClient;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class InsertExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(InsertExecutor.class);

    private final Catalog catalog;
    private final BeClient beClient;

    public InsertExecutor(Catalog catalog, BeClient beClient) {
        this.catalog = catalog;
        this.beClient = beClient;
    }

    public QueryResult execute(String currentDb, ParsedStatement.InsertStatement stmt) {
        try {
            String dbName = stmt.getDatabaseName();
            if (dbName == null) dbName = currentDb;
            if (dbName == null) return QueryResult.error("No database selected");

            Database db = catalog.getDatabase(dbName);
            Table table = db.getTable(stmt.getTableName());
            if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

            TableSchema schema = table.getSchema();
            List<String> insertColumns = stmt.getColumns();
            if (insertColumns == null) {
                insertColumns = new ArrayList<>();
                for (int i = 0; i < schema.getColumnCount(); i++) {
                    insertColumns.add(schema.getColumn(i).getName());
                }
            }

            DistributionInfo distInfo = table.getDistributionInfo();
            int[] distColIndices = new int[distInfo.getDistributionColumns().size()];
            for (int i = 0; i < distInfo.getDistributionColumns().size(); i++) {
                String distCol = distInfo.getDistributionColumns().get(i);
                distColIndices[i] = indexOf(insertColumns, distCol);
                if (distColIndices[i] < 0) {
                    return QueryResult.error("Distribution column not in insert columns: " + distCol);
                }
            }

            if (table.getPartitions().isEmpty()) return QueryResult.error("No partitions for table: " + table.getName());

            int buckets = distInfo.getBuckets();
            int partColIdx = -1;
            if (table.isRangePartitioned()) {
                partColIdx = indexOf(insertColumns, table.getPartitionColumn());
            }

            Map<Long, Map<Integer, List<List<Expr>>>> partitionBucketRows = new HashMap<>();
            for (List<Expr> row : stmt.getRows()) {
                Partition targetPartition;
                if (partColIdx >= 0) {
                    Expr partExpr = row.get(partColIdx);
                    Comparable partValue = extractComparable(partExpr);
                    targetPartition = table.findPartitionForValue(partValue);
                    if (targetPartition == null) {
                        return QueryResult.error("No partition found for value: " + partValue);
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

            long txnId = catalog.nextId();
            long totalInserted = 0;

            for (Partition partition : table.getPartitions()) {
                Map<Integer, List<List<Expr>>> bucketRows = partitionBucketRows.get(partition.getPartitionId());
                if (bucketRows == null) continue;

                List<Tablet> tablets = partition.getTablets();
                for (Map.Entry<Integer, List<List<Expr>>> entry : bucketRows.entrySet()) {
                    int bucket = entry.getKey();
                    List<List<Expr>> rows = entry.getValue();

                    Tablet tablet = tablets.get(bucket % tablets.size());
                    ColumnBatch batch = buildBatch(rows, insertColumns, schema);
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

                    if (successCount < quorum) {
                        return QueryResult.error("Failed to write quorum for tablet: " + tablet.getTabletId()
                                + " (success=" + successCount + ", quorum=" + quorum + ")");
                    }
                    totalInserted += rows.size();
                }
            }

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
                        } catch (Exception e) {
                            LOG.warn("PublishVersion to replica {} failed: {}",
                                    replica.getReplicaId(), e.getMessage());
                        }
                    }
                }
                partition.setVisibleVersion(newVersion);
            }

            if (!table.getMaterializedViews().isEmpty()) {
                try {
                    updateMaterializedViews(table, stmt, insertColumns);
                } catch (Exception e) {
                    LOG.warn("Failed to update materialized views: {}", e.getMessage());
                }
            }

            return QueryResult.ok("Inserted " + totalInserted + " rows");
        } catch (Exception e) {
            LOG.error("Insert execution failed", e);
            return QueryResult.error(e.getMessage());
        }
    }

    private int computeBucket(List<Expr> row, int[] distColIndices, int buckets) {
        int hash = 0;
        for (int idx : distColIndices) {
            Expr expr = row.get(idx);
            String value = expr instanceof LiteralExpr ? ((LiteralExpr) expr).getValue() : expr.toString();
            hash = 31 * hash + Objects.hashCode(value);
        }
        return Math.abs(hash) % buckets;
    }

    private ColumnBatch buildBatch(List<List<Expr>> rows, List<String> insertColumns, TableSchema schema) {
        int rowCount = rows.size();
        int colCount = schema.getColumnCount();
        ColumnVector[] columns = new ColumnVector[colCount];

        for (int c = 0; c < colCount; c++) {
            ColumnDefinition colDef = schema.getColumn(c);
            columns[c] = VectorFactory.create(colDef.getDataType(), rowCount);
        }

        for (List<Expr> row : rows) {
            for (int c = 0; c < colCount; c++) {
                String colName = schema.getColumn(c).getName();
                int srcIdx = indexOf(insertColumns, colName);
                DataType type = schema.getColumn(c).getDataType();

                if (srcIdx < 0 || srcIdx >= row.size()) {
                    columns[c].appendNull();
                    continue;
                }

                Expr expr = row.get(srcIdx);
                if (expr instanceof LiteralExpr) {
                    LiteralExpr lit = (LiteralExpr) expr;
                    if (lit.isNull()) {
                        columns[c].appendNull();
                    } else {
                        appendTypedValue(columns[c], type, lit.getValue());
                    }
                } else {
                    columns[c].appendString(expr.toString());
                }
            }
        }

        return new ColumnBatch(schema, columns, rowCount);
    }

    private void appendTypedValue(ColumnVector vec, DataType type, String value) {
        String cleaned = value;
        if (cleaned.startsWith("'") && cleaned.endsWith("'") && cleaned.length() >= 2) {
            cleaned = cleaned.substring(1, cleaned.length() - 1);
        }

        switch (type) {
            case BOOLEAN:
                vec.appendBoolean("1".equals(cleaned) || "true".equalsIgnoreCase(cleaned));
                break;
            case INT:
            case DATE:
                vec.appendInt(Integer.parseInt(cleaned));
                break;
            case BIGINT:
            case TIMESTAMP:
                vec.appendLong(Long.parseLong(cleaned));
                break;
            case FLOAT:
                vec.appendFloat(Float.parseFloat(cleaned));
                break;
            case DOUBLE:
                vec.appendDouble(Double.parseDouble(cleaned));
                break;
            case VARCHAR:
                vec.appendString(cleaned);
                break;
            default:
                vec.appendString(cleaned);
        }
    }

    public QueryResult executeUpdate(String dbName, ParsedStatement.UpdateStatement stmt) {
        try {
            if (dbName == null) return QueryResult.error("No database selected");
            Database db = catalog.getDatabase(dbName);
            Table table = db.getTable(stmt.getTableName());
            if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

            long totalAffected = 0;
            long txnId = catalog.nextId();

            for (Partition partition : table.getPartitions()) {
                for (Tablet tablet : partition.getTablets()) {
                    long affected = 0;
                    for (Replica replica : tablet.getReplicas()) {
                        Backend backend = catalog.getBackend(replica.getBackendId());
                        if (backend == null || !backend.isAlive()) continue;
                        try {
                            long a = beClient.mutateTablet(backend.getHost(), backend.getPort(),
                                    tablet.getTabletId(), txnId, partition.getVisibleVersion(),
                                    "UPDATE", stmt.getWhere(), stmt.getAssignments(), table.getSchema());
                            affected = Math.max(affected, a);
                        } catch (Exception e) {
                            LOG.warn("Mutate replica {} failed: {}", replica.getReplicaId(), e.getMessage());
                        }
                    }
                    totalAffected += affected;
                }
            }

            publishVersionAllReplicas(table, txnId);
            return QueryResult.ok("Updated " + totalAffected + " rows");
        } catch (Exception e) {
            LOG.error("Update execution failed", e);
            return QueryResult.error(e.getMessage());
        }
    }

    public QueryResult executeDelete(String dbName, ParsedStatement.DeleteStatement stmt) {
        try {
            if (dbName == null) return QueryResult.error("No database selected");
            Database db = catalog.getDatabase(dbName);
            Table table = db.getTable(stmt.getTableName());
            if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

            long totalAffected = 0;
            long txnId = catalog.nextId();

            for (Partition partition : table.getPartitions()) {
                for (Tablet tablet : partition.getTablets()) {
                    long affected = 0;
                    for (Replica replica : tablet.getReplicas()) {
                        Backend backend = catalog.getBackend(replica.getBackendId());
                        if (backend == null || !backend.isAlive()) continue;
                        try {
                            long a = beClient.mutateTablet(backend.getHost(), backend.getPort(),
                                    tablet.getTabletId(), txnId, partition.getVisibleVersion(),
                                    "DELETE", stmt.getWhere(), null, table.getSchema());
                            affected = Math.max(affected, a);
                        } catch (Exception e) {
                            LOG.warn("Mutate replica {} failed: {}", replica.getReplicaId(), e.getMessage());
                        }
                    }
                    totalAffected += affected;
                }
            }

            publishVersionAllReplicas(table, txnId);
            return QueryResult.ok("Deleted " + totalAffected + " rows");
        } catch (Exception e) {
            LOG.error("Delete execution failed", e);
            return QueryResult.error(e.getMessage());
        }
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

    private void updateMaterializedViews(Table table, ParsedStatement.InsertStatement stmt,
                                           List<String> insertColumns) {
        for (MaterializedView mv : table.getMaterializedViews()) {
            Table mvTable = mv.getMvTable();
            if (mvTable == null) continue;

            TableSchema mvSchema = mv.getMvSchema();
            int mvColCount = mvSchema.getColumnCount();

            Map<String, Map<String, Object>> aggregated = new HashMap<>();

            for (List<Expr> row : stmt.getRows()) {
                StringBuilder keyBuilder = new StringBuilder();
                for (String gbCol : mv.getGroupByColumns()) {
                    int idx = indexOf(insertColumns, gbCol);
                    String val = idx >= 0 && idx < row.size() && row.get(idx) instanceof LiteralExpr
                            ? ((LiteralExpr) row.get(idx)).getValue() : "NULL";
                    keyBuilder.append(val).append("|");
                }
                String groupKey = keyBuilder.toString();

                Map<String, Object> aggValues = aggregated.get(groupKey);
                if (aggValues == null) {
                    aggValues = new HashMap<>();
                    for (String gbCol : mv.getGroupByColumns()) {
                        int idx = indexOf(insertColumns, gbCol);
                        String val = idx >= 0 && idx < row.size() && row.get(idx) instanceof LiteralExpr
                                ? ((LiteralExpr) row.get(idx)).getValue() : null;
                        aggValues.put("__gb_" + gbCol, val);
                    }
                    aggregated.put(groupKey, aggValues);
                }

                for (MaterializedView.AggregateSpec agg : mv.getAggregates()) {
                    String func = agg.getFunctionName().toUpperCase();
                    String srcCol = agg.getSourceColumn();
                    String mvCol = agg.getMvColumn();

                    double parsedVal = 0;
                    if (srcCol != null) {
                        int idx = indexOf(insertColumns, srcCol);
                        if (idx >= 0 && idx < row.size() && row.get(idx) instanceof LiteralExpr) {
                            String v = ((LiteralExpr) row.get(idx)).getValue();
                            if (v != null) {
                                try { parsedVal = Double.parseDouble(v.replace("'", "")); }
                                catch (NumberFormatException ignored) {}
                            }
                        }
                    }
                    final double currentVal = parsedVal;

                    switch (func) {
                        case "COUNT":
                            aggValues.merge(mvCol, 1L, (a, b) -> ((Number) a).longValue() + 1);
                            break;
                        case "SUM":
                            aggValues.merge(mvCol, currentVal, (a, b) -> ((Number) a).doubleValue() + currentVal);
                            break;
                        case "MIN":
                            aggValues.merge(mvCol, currentVal, (a, b) ->
                                    Math.min(((Number) a).doubleValue(), currentVal));
                            break;
                        case "MAX":
                            aggValues.merge(mvCol, currentVal, (a, b) ->
                                    Math.max(((Number) a).doubleValue(), currentVal));
                            break;
                    }
                }
            }

            List<Tablet> mvTablets = mvTable.getAllTablets();
            if (mvTablets.isEmpty()) continue;

            int mvBuckets = mvTable.getDistributionInfo().getBuckets();
            long mvTxnId = catalog.nextId();

            for (Map.Entry<String, Map<String, Object>> entry : aggregated.entrySet()) {
                Map<String, Object> vals = entry.getValue();

                ColumnVector[] cols = new ColumnVector[mvColCount];
                for (int c = 0; c < mvColCount; c++) {
                    cols[c] = VectorFactory.create(mvSchema.getColumn(c).getDataType(), 1);
                }

                int colIdx = 0;
                for (String gbCol : mv.getGroupByColumns()) {
                    String val = (String) vals.get("__gb_" + gbCol);
                    appendTypedValue(cols[colIdx], mvSchema.getColumn(colIdx).getDataType(),
                            val != null ? val : "");
                    colIdx++;
                }

                for (MaterializedView.AggregateSpec agg : mv.getAggregates()) {
                    Object aggVal = vals.get(agg.getMvColumn());
                    if (aggVal instanceof Long) {
                        cols[colIdx].appendLong((Long) aggVal);
                    } else if (aggVal instanceof Double) {
                        appendTypedValue(cols[colIdx], mvSchema.getColumn(colIdx).getDataType(),
                                String.valueOf(aggVal));
                    } else {
                        cols[colIdx].appendNull();
                    }
                    colIdx++;
                }

                ColumnBatch mvBatch = new ColumnBatch(mvSchema, cols, 1);

                int bucket = Math.abs(entry.getKey().hashCode()) % mvBuckets;
                Tablet tablet = mvTablets.get(bucket % mvTablets.size());

                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend == null || !backend.isAlive()) continue;
                    try {
                        beClient.ingestTablet(backend.getHost(), backend.getPort(),
                                tablet.getTabletId(), mvTxnId, mvBatch);
                    } catch (Exception e) {
                        LOG.warn("Failed to update MV replica {}: {}", replica.getReplicaId(), e.getMessage());
                    }
                }
            }

            publishVersionAllReplicas(mvTable, mvTxnId);
        }
    }

    private Comparable extractComparable(Expr expr) {
        if (expr instanceof LiteralExpr) {
            String val = ((LiteralExpr) expr).getValue();
            if (val == null) return null;
            String cleaned = val;
            if (cleaned.startsWith("'") && cleaned.endsWith("'") && cleaned.length() >= 2) {
                cleaned = cleaned.substring(1, cleaned.length() - 1);
            }
            try {
                return Long.parseLong(cleaned);
            } catch (NumberFormatException e) {
                try {
                    return Double.parseDouble(cleaned);
                } catch (NumberFormatException e2) {
                    return cleaned;
                }
            }
        }
        return expr.toString();
    }

    private int indexOf(List<String> list, String target) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i).equalsIgnoreCase(target)) return i;
        }
        return -1;
    }
}

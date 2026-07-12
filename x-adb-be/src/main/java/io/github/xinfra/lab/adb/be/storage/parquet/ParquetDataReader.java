package io.github.xinfra.lab.adb.be.storage.parquet;

import io.github.xinfra.lab.adb.common.expr.BatchFilter;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.SelectionVector;
import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.Converter;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class ParquetDataReader {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetDataReader.class);

    public static List<ColumnBatch> read(String filePath, TableSchema fullSchema,
                                          List<String> requiredColumns,
                                          Expr predicate, long limit) throws IOException {
        List<String> readColumns = requiredColumns;
        if (readColumns == null || readColumns.isEmpty()) {
            readColumns = new ArrayList<>();
            for (int i = 0; i < fullSchema.getColumnCount(); i++) {
                readColumns.add(fullSchema.getColumn(i).getName());
            }
        }

        if (predicate != null) {
            List<String> predicateColumns = extractColumnsFromPredicate(predicate);
            for (String col : predicateColumns) {
                if (!readColumns.contains(col) && fullSchema.hasColumn(col)) {
                    readColumns.add(col);
                }
            }
        }

        TableSchema readSchema = fullSchema.project(readColumns);
        Configuration conf = new Configuration();
        conf.set("fs.file.impl", org.apache.hadoop.fs.LocalFileSystem.class.getName());

        ColumnBatchReadSupport readSupport = new ColumnBatchReadSupport(readSchema);

        Path path = new Path("file://" + filePath);
        ParquetReader.Builder<Object[]> readerBuilder = ParquetReader.builder(readSupport, path)
                .withConf(conf);

        if (predicate != null) {
            FilterPredicate parquetFilter = ParquetFilterConverter.convert(predicate, readSchema);
            if (parquetFilter != null) {
                readerBuilder = readerBuilder.withFilter(FilterCompat.get(parquetFilter));
            }
        }

        ParquetReader<Object[]> reader = readerBuilder.build();

        List<ColumnBatch> result = new ArrayList<>();
        int batchSize = ColumnBatch.DEFAULT_BATCH_SIZE;
        long totalRead = 0;

        while (true) {
            if (limit > 0 && totalRead >= limit) break;

            ColumnVector[] columns = new ColumnVector[readSchema.getColumnCount()];
            for (int c = 0; c < readSchema.getColumnCount(); c++) {
                columns[c] = VectorFactory.create(readSchema.getColumn(c).getDataType(), batchSize);
            }

            int rowsInBatch = 0;
            while (rowsInBatch < batchSize) {
                Object[] record = reader.read();
                if (record == null) break;

                for (int c = 0; c < readSchema.getColumnCount(); c++) {
                    Object val = record[c];
                    if (val == null) {
                        columns[c].appendNull();
                    } else {
                        appendObject(columns[c], val, readSchema.getColumn(c).getDataType());
                    }
                }
                rowsInBatch++;
            }

            if (rowsInBatch == 0) break;

            ColumnBatch batch = new ColumnBatch(readSchema, columns, rowsInBatch);

            if (predicate != null) {
                batch = BatchFilter.filter(batch, predicate, readSchema);
            }

            if (batch.getRowCount() > 0) {
                if (requiredColumns != null && !requiredColumns.isEmpty()) {
                    boolean needProjection = false;
                    for (int c = 0; c < readSchema.getColumnCount(); c++) {
                        if (!requiredColumns.contains(readSchema.getColumn(c).getName())) {
                            needProjection = true;
                            break;
                        }
                    }
                    if (needProjection) {
                        TableSchema outputSchema = fullSchema.project(requiredColumns);
                        int[] indices = new int[requiredColumns.size()];
                        for (int i = 0; i < requiredColumns.size(); i++) {
                            indices[i] = readSchema.getColumnIndex(requiredColumns.get(i));
                        }
                        batch = BatchFilter.project(batch, indices);
                    }
                }

                result.add(batch);
                totalRead += batch.getRowCount();
            }
        }

        reader.close();
        return result;
    }

    public static List<ColumnBatch> readLateMaterialized(
            String filePath, TableSchema fullSchema,
            List<String> filterColumns, List<String> remainingColumns,
            Expr predicate, long limit) throws IOException {

        List<String> allColumns = new ArrayList<>(filterColumns);
        for (String col : remainingColumns) {
            if (!allColumns.contains(col)) allColumns.add(col);
        }
        return read(filePath, fullSchema, allColumns, predicate, limit);
    }

    private static void appendObject(ColumnVector vec, Object val, DataType type) {
        switch (type) {
            case BOOLEAN: vec.appendBoolean((Boolean) val); break;
            case INT: case DATE: vec.appendInt((Integer) val); break;
            case BIGINT: case TIMESTAMP: vec.appendLong((Long) val); break;
            case FLOAT: vec.appendFloat((Float) val); break;
            case DOUBLE: vec.appendDouble((Double) val); break;
            case VARCHAR: vec.appendString((String) val); break;
            case DECIMAL: vec.appendBytes((byte[]) val); break;
            default: vec.appendString(String.valueOf(val)); break;
        }
    }

    private static List<String> extractColumnsFromPredicate(Expr expr) {
        List<String> columns = new ArrayList<>();
        collectPredicateColumns(expr, columns);
        return columns;
    }

    private static void collectPredicateColumns(Expr expr, List<String> columns) {
        if (expr instanceof io.github.xinfra.lab.adb.common.expr.ColumnRef) {
            String name = ((io.github.xinfra.lab.adb.common.expr.ColumnRef) expr).getColumnName();
            if (!columns.contains(name)) columns.add(name);
        } else if (expr instanceof io.github.xinfra.lab.adb.common.expr.BinaryExpr) {
            io.github.xinfra.lab.adb.common.expr.BinaryExpr bin = (io.github.xinfra.lab.adb.common.expr.BinaryExpr) expr;
            collectPredicateColumns(bin.getLeft(), columns);
            collectPredicateColumns(bin.getRight(), columns);
        } else if (expr instanceof io.github.xinfra.lab.adb.common.expr.UnaryExpr) {
            collectPredicateColumns(((io.github.xinfra.lab.adb.common.expr.UnaryExpr) expr).getOperand(), columns);
        } else if (expr instanceof io.github.xinfra.lab.adb.common.expr.IsNullExpr) {
            collectPredicateColumns(((io.github.xinfra.lab.adb.common.expr.IsNullExpr) expr).getOperand(), columns);
        }
    }

    private static class ColumnBatchReadSupport extends ReadSupport<Object[]> {

        private final TableSchema readSchema;

        ColumnBatchReadSupport(TableSchema readSchema) {
            this.readSchema = readSchema;
        }

        @Override
        public ReadContext init(org.apache.hadoop.conf.Configuration configuration,
                                Map<String, String> keyValueMetaData,
                                MessageType fileSchema) {
            MessageType requestedSchema = ParquetSchemaConverter.toParquetSchema(readSchema);
            return new ReadContext(requestedSchema);
        }

        @Override
        public RecordMaterializer<Object[]> prepareForRead(Configuration configuration,
                                                            Map<String, String> keyValueMetaData,
                                                            MessageType fileSchema,
                                                            ReadContext readContext) {
            return new ColumnBatchMaterializer(readContext.getRequestedSchema(), readSchema);
        }
    }

    private static class ColumnBatchMaterializer extends RecordMaterializer<Object[]> {

        private final RowGroupConverter root;

        ColumnBatchMaterializer(MessageType schema, TableSchema tableSchema) {
            this.root = new RowGroupConverter(schema, tableSchema);
        }

        @Override
        public Object[] getCurrentRecord() {
            return root.getCurrentRecord();
        }

        @Override
        public GroupConverter getRootConverter() {
            return root;
        }
    }

    private static class RowGroupConverter extends GroupConverter {

        private final Converter[] converters;
        private final Object[] currentRecord;
        private final int fieldCount;

        RowGroupConverter(MessageType schema, TableSchema tableSchema) {
            this.fieldCount = schema.getFieldCount();
            this.converters = new Converter[fieldCount];
            this.currentRecord = new Object[fieldCount];

            for (int i = 0; i < fieldCount; i++) {
                Type field = schema.getType(i);
                String fieldName = field.getName();
                DataType dataType = tableSchema.hasColumn(fieldName)
                        ? tableSchema.getColumn(fieldName).getDataType()
                        : DataType.VARCHAR;
                converters[i] = new FieldConverter(i, dataType);
            }
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            return converters[fieldIndex];
        }

        @Override
        public void start() {
            for (int i = 0; i < fieldCount; i++) {
                currentRecord[i] = null;
            }
        }

        @Override
        public void end() {
        }

        Object[] getCurrentRecord() {
            return currentRecord;
        }

        private class FieldConverter extends PrimitiveConverter {
            private final int index;
            private final DataType dataType;

            FieldConverter(int index, DataType dataType) {
                this.index = index;
                this.dataType = dataType;
            }

            @Override
            public void addBoolean(boolean value) {
                currentRecord[index] = value;
            }

            @Override
            public void addInt(int value) {
                currentRecord[index] = value;
            }

            @Override
            public void addLong(long value) {
                currentRecord[index] = value;
            }

            @Override
            public void addFloat(float value) {
                currentRecord[index] = value;
            }

            @Override
            public void addDouble(double value) {
                currentRecord[index] = value;
            }

            @Override
            public void addBinary(Binary value) {
                if (dataType == DataType.VARCHAR) {
                    currentRecord[index] = value.toStringUsingUTF8();
                } else {
                    currentRecord[index] = value.getBytes();
                }
            }
        }
    }
}

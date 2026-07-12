package io.github.xinfra.lab.adb.be.storage.parquet;

import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.MessageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class ParquetDataWriter {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetDataWriter.class);

    public static long write(String filePath, TableSchema schema, List<ColumnBatch> batches) throws IOException {
        return write(filePath, schema, batches, ParquetWriteConfig.defaultConfig());
    }

    public static long write(String filePath, TableSchema schema, List<ColumnBatch> batches,
                              ParquetWriteConfig config) throws IOException {
        MessageType parquetSchema = ParquetSchemaConverter.toParquetSchema(schema);
        RowWriteSupport writeSupport = new RowWriteSupport(parquetSchema, schema);

        Configuration conf = new Configuration();
        conf.set("fs.file.impl", org.apache.hadoop.fs.LocalFileSystem.class.getName());

        Path path = new Path("file://" + filePath);

        ParquetWriter.Builder<RowRecord, ?> builder = new RowParquetWriterBuilder(path, writeSupport)
                .withConf(conf)
                .withCompressionCodec(config.getCompressionCodec())
                .withRowGroupSize(config.getRowGroupSize())
                .withPageSize(config.getPageSize())
                .withDictionaryPageSize((int) config.getDictionaryPageSizeThreshold())
                .withWriteMode(org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE);

        for (int i = 0; i < schema.getColumnCount(); i++) {
            String colName = schema.getColumn(i).getName();
            builder = builder.withBloomFilterEnabled(colName, true);
            builder = builder.withDictionaryEncoding(colName, config.isDictionaryEnabled(colName));
        }

        ParquetWriter<RowRecord> writer = builder.build();

        long totalRows = 0;
        try {
            for (ColumnBatch batch : batches) {
                for (int row = 0; row < batch.getRowCount(); row++) {
                    writer.write(new RowRecord(batch, row));
                    totalRows++;
                }
            }
        } finally {
            writer.close();
        }

        LOG.debug("Wrote {} rows to {} (compression={}, dict={})", totalRows, filePath,
                config.getCompressionCodec(), config.isDictionaryEncodingEnabled());
        return totalRows;
    }

    static class RowRecord {
        final ColumnBatch batch;
        final int row;

        RowRecord(ColumnBatch batch, int row) {
            this.batch = batch;
            this.row = row;
        }
    }

    private static class RowParquetWriterBuilder
            extends ParquetWriter.Builder<RowRecord, RowParquetWriterBuilder> {

        private final WriteSupport<RowRecord> writeSupport;

        RowParquetWriterBuilder(Path path, WriteSupport<RowRecord> writeSupport) {
            super(path);
            this.writeSupport = writeSupport;
        }

        @Override
        protected RowParquetWriterBuilder self() {
            return this;
        }

        @Override
        protected WriteSupport<RowRecord> getWriteSupport(Configuration conf) {
            return writeSupport;
        }
    }

    private static class RowWriteSupport extends WriteSupport<RowRecord> {

        private final MessageType parquetSchema;
        private final TableSchema tableSchema;
        private RecordConsumer recordConsumer;

        RowWriteSupport(MessageType parquetSchema, TableSchema tableSchema) {
            this.parquetSchema = parquetSchema;
            this.tableSchema = tableSchema;
        }

        @Override
        public WriteContext init(Configuration configuration) {
            return new WriteContext(parquetSchema, Collections.emptyMap());
        }

        @Override
        public void prepareForWrite(RecordConsumer recordConsumer) {
            this.recordConsumer = recordConsumer;
        }

        @Override
        public void write(RowRecord record) {
            int colCount = tableSchema.getColumnCount();
            recordConsumer.startMessage();
            for (int col = 0; col < colCount; col++) {
                ColumnVector vec = record.batch.getColumn(col);
                if (!vec.isNull(record.row)) {
                    String fieldName = tableSchema.getColumn(col).getName();
                    recordConsumer.startField(fieldName, col);
                    writeValue(recordConsumer, vec, col, record.row);
                    recordConsumer.endField(fieldName, col);
                }
            }
            recordConsumer.endMessage();
        }

        private void writeValue(RecordConsumer consumer, ColumnVector vec, int col, int row) {
            DataType type = tableSchema.getColumn(col).getDataType();
            switch (type) {
                case BOOLEAN:
                    consumer.addBoolean(vec.getBoolean(row));
                    break;
                case INT:
                case DATE:
                    consumer.addInteger(vec.getInt(row));
                    break;
                case BIGINT:
                case TIMESTAMP:
                    consumer.addLong(vec.getLong(row));
                    break;
                case FLOAT:
                    consumer.addFloat(vec.getFloat(row));
                    break;
                case DOUBLE:
                    consumer.addDouble(vec.getDouble(row));
                    break;
                case VARCHAR:
                    consumer.addBinary(Binary.fromString(vec.getString(row)));
                    break;
                case DECIMAL:
                    consumer.addBinary(Binary.fromConstantByteArray(vec.getBytes(row)));
                    break;
                default:
                    consumer.addBinary(Binary.fromString(String.valueOf(vec.getString(row))));
            }
        }
    }
}

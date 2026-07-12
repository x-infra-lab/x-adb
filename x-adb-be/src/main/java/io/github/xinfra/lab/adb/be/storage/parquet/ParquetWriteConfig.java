package io.github.xinfra.lab.adb.be.storage.parquet;

import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class ParquetWriteConfig {

    private final CompressionCodecName compressionCodec;
    private final int rowGroupSize;
    private final int pageSize;
    private final boolean dictionaryEncodingEnabled;
    private final long dictionaryPageSizeThreshold;
    private final Map<String, Boolean> columnDictionaryOverrides;

    private ParquetWriteConfig(Builder builder) {
        this.compressionCodec = builder.compressionCodec;
        this.rowGroupSize = builder.rowGroupSize;
        this.pageSize = builder.pageSize;
        this.dictionaryEncodingEnabled = builder.dictionaryEncodingEnabled;
        this.dictionaryPageSizeThreshold = builder.dictionaryPageSizeThreshold;
        this.columnDictionaryOverrides = Collections.unmodifiableMap(builder.columnDictionaryOverrides);
    }

    public static ParquetWriteConfig defaultConfig() {
        return new Builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public CompressionCodecName getCompressionCodec() { return compressionCodec; }
    public int getRowGroupSize() { return rowGroupSize; }
    public int getPageSize() { return pageSize; }
    public boolean isDictionaryEncodingEnabled() { return dictionaryEncodingEnabled; }
    public long getDictionaryPageSizeThreshold() { return dictionaryPageSizeThreshold; }

    public boolean isDictionaryEnabled(String columnName) {
        Boolean override = columnDictionaryOverrides.get(columnName);
        if (override != null) return override;
        return dictionaryEncodingEnabled;
    }

    public Map<String, Boolean> getColumnDictionaryOverrides() { return columnDictionaryOverrides; }

    public static ParquetWriteConfig fromProperties(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) return defaultConfig();

        Builder builder = builder();

        String compression = properties.get("compression");
        if (compression != null) {
            try {
                builder.compressionCodec(CompressionCodecName.valueOf(compression.toUpperCase()));
            } catch (IllegalArgumentException ignored) {}
        }

        String dictCols = properties.get("dictionary_columns");
        if (dictCols != null && !dictCols.isEmpty()) {
            for (String col : dictCols.split(",")) {
                builder.enableDictionary(col.trim());
            }
        }

        return builder.build();
    }

    public static class Builder {
        private CompressionCodecName compressionCodec = CompressionCodecName.SNAPPY;
        private int rowGroupSize = 128 * 1024 * 1024;
        private int pageSize = 64 * 1024;
        private boolean dictionaryEncodingEnabled = true;
        private long dictionaryPageSizeThreshold = 1024 * 1024;
        private final Map<String, Boolean> columnDictionaryOverrides = new HashMap<>();

        public Builder compressionCodec(CompressionCodecName codec) {
            this.compressionCodec = codec;
            return this;
        }

        public Builder rowGroupSize(int size) {
            this.rowGroupSize = size;
            return this;
        }

        public Builder pageSize(int size) {
            this.pageSize = size;
            return this;
        }

        public Builder dictionaryEncodingEnabled(boolean enabled) {
            this.dictionaryEncodingEnabled = enabled;
            return this;
        }

        public Builder dictionaryPageSizeThreshold(long threshold) {
            this.dictionaryPageSizeThreshold = threshold;
            return this;
        }

        public Builder enableDictionary(String columnName) {
            this.columnDictionaryOverrides.put(columnName, true);
            return this;
        }

        public Builder disableDictionary(String columnName) {
            this.columnDictionaryOverrides.put(columnName, false);
            return this;
        }

        public ParquetWriteConfig build() {
            return new ParquetWriteConfig(this);
        }
    }
}

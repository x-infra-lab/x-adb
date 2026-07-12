package io.github.xinfra.lab.adb.be.storage.parquet;

import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.DataType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

import java.util.ArrayList;
import java.util.List;

public final class ParquetSchemaConverter {

    private ParquetSchemaConverter() {
    }

    public static MessageType toParquetSchema(TableSchema schema) {
        List<Type> fields = new ArrayList<>();
        for (int i = 0; i < schema.getColumnCount(); i++) {
            ColumnDefinition col = schema.getColumn(i);
            fields.add(toParquetType(col));
        }
        return new MessageType("table", fields);
    }

    public static MessageType toParquetSchema(TableSchema schema, List<String> requiredColumns) {
        if (requiredColumns == null || requiredColumns.isEmpty()) {
            return toParquetSchema(schema);
        }
        List<Type> fields = new ArrayList<>();
        for (String colName : requiredColumns) {
            ColumnDefinition col = schema.getColumn(colName);
            fields.add(toParquetType(col));
        }
        return new MessageType("table", fields);
    }

    private static Type toParquetType(ColumnDefinition col) {
        Type.Repetition rep = col.isNullable() ? Type.Repetition.OPTIONAL : Type.Repetition.REQUIRED;

        switch (col.getDataType()) {
            case BOOLEAN:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BOOLEAN, rep)
                        .named(col.getName());
            case INT:
            case DATE:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, rep)
                        .named(col.getName());
            case BIGINT:
            case TIMESTAMP:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, rep)
                        .named(col.getName());
            case FLOAT:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.FLOAT, rep)
                        .named(col.getName());
            case DOUBLE:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.DOUBLE, rep)
                        .named(col.getName());
            case VARCHAR:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, rep)
                        .as(LogicalTypeAnnotation.stringType())
                        .named(col.getName());
            case DECIMAL:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, rep)
                        .named(col.getName());
            default:
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, rep)
                        .as(LogicalTypeAnnotation.stringType())
                        .named(col.getName());
        }
    }

    public static DataType fromParquetType(PrimitiveType.PrimitiveTypeName pType, LogicalTypeAnnotation annotation) {
        switch (pType) {
            case BOOLEAN: return DataType.BOOLEAN;
            case INT32: return DataType.INT;
            case INT64: return DataType.BIGINT;
            case FLOAT: return DataType.FLOAT;
            case DOUBLE: return DataType.DOUBLE;
            case BINARY:
                if (annotation instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation) {
                    return DataType.VARCHAR;
                }
                return DataType.DECIMAL;
            default: return DataType.VARCHAR;
        }
    }
}

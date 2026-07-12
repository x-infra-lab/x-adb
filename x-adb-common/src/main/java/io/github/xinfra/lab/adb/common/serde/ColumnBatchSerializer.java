package io.github.xinfra.lab.adb.common.serde;

import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

public final class ColumnBatchSerializer {

    private static final int MAGIC = 0x58414442; // "XADB"
    private static final int VERSION = 1;

    private ColumnBatchSerializer() {
    }

    public static byte[] serialize(ColumnBatch batch) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(estimateSize(batch));
            DataOutputStream out = new DataOutputStream(baos);

            out.writeInt(MAGIC);
            out.writeInt(VERSION);

            TableSchema schema = batch.getSchema();
            int colCount = batch.getColumnCount();
            int rowCount = batch.getRowCount();
            out.writeInt(colCount);
            out.writeInt(rowCount);

            for (int c = 0; c < colCount; c++) {
                ColumnDefinition col = schema.getColumn(c);
                writeString(out, col.getName());
                out.writeInt(col.getDataType().ordinal());
            }

            for (int c = 0; c < colCount; c++) {
                ColumnVector vec = batch.getColumn(c);
                DataType dt = vec.getDataType();

                byte[] nullBitmap = new byte[(rowCount + 7) / 8];
                for (int r = 0; r < rowCount; r++) {
                    if (vec.isNull(r)) {
                        nullBitmap[r / 8] |= (1 << (r % 8));
                    }
                }
                out.writeInt(nullBitmap.length);
                out.write(nullBitmap);

                for (int r = 0; r < rowCount; r++) {
                    if (vec.isNull(r)) continue;
                    writeValue(out, vec, dt, r);
                }
            }

            out.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException("Serialization failed", e);
        }
    }

    public static ColumnBatch deserialize(byte[] data) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(data));

            int magic = in.readInt();
            if (magic != MAGIC) {
                throw new IOException("Invalid magic: 0x" + Integer.toHexString(magic));
            }
            int version = in.readInt();
            if (version != VERSION) {
                throw new IOException("Unsupported version: " + version);
            }

            int colCount = in.readInt();
            int rowCount = in.readInt();

            TableSchema.Builder schemaBuilder = TableSchema.builder();
            DataType[] types = new DataType[colCount];
            for (int c = 0; c < colCount; c++) {
                String name = readString(in);
                int ordinal = in.readInt();
                DataType dt = DataType.values()[ordinal];
                types[c] = dt;
                schemaBuilder.addColumn(name, dt);
            }
            TableSchema schema = schemaBuilder.build();

            ColumnVector[] columns = new ColumnVector[colCount];
            for (int c = 0; c < colCount; c++) {
                DataType dt = types[c];
                ColumnVector vec = VectorFactory.create(dt, rowCount);

                int bitmapLen = in.readInt();
                byte[] nullBitmap = new byte[bitmapLen];
                in.readFully(nullBitmap);

                for (int r = 0; r < rowCount; r++) {
                    boolean isNull = (nullBitmap[r / 8] & (1 << (r % 8))) != 0;
                    if (isNull) {
                        vec.appendNull();
                    } else {
                        readValue(in, vec, dt);
                    }
                }
                columns[c] = vec;
            }

            return new ColumnBatch(schema, columns, rowCount);
        } catch (IOException e) {
            throw new RuntimeException("Deserialization failed", e);
        }
    }

    private static void writeValue(DataOutputStream out, ColumnVector vec, DataType dt, int row) throws IOException {
        switch (dt) {
            case BOOLEAN:
                out.writeBoolean(vec.getBoolean(row));
                break;
            case INT:
            case DATE:
                out.writeInt(vec.getInt(row));
                break;
            case BIGINT:
            case TIMESTAMP:
                out.writeLong(vec.getLong(row));
                break;
            case FLOAT:
                out.writeFloat(vec.getFloat(row));
                break;
            case DOUBLE:
                out.writeDouble(vec.getDouble(row));
                break;
            case VARCHAR:
                writeString(out, vec.getString(row));
                break;
            case DECIMAL:
                byte[] bytes = vec.getBytes(row);
                out.writeInt(bytes.length);
                out.write(bytes);
                break;
            default:
                throw new IOException("Unsupported type: " + dt);
        }
    }

    private static void readValue(DataInputStream in, ColumnVector vec, DataType dt) throws IOException {
        switch (dt) {
            case BOOLEAN:
                vec.appendBoolean(in.readBoolean());
                break;
            case INT:
            case DATE:
                vec.appendInt(in.readInt());
                break;
            case BIGINT:
            case TIMESTAMP:
                vec.appendLong(in.readLong());
                break;
            case FLOAT:
                vec.appendFloat(in.readFloat());
                break;
            case DOUBLE:
                vec.appendDouble(in.readDouble());
                break;
            case VARCHAR:
                vec.appendString(readString(in));
                break;
            case DECIMAL:
                int len = in.readInt();
                byte[] bytes = new byte[len];
                in.readFully(bytes);
                vec.appendBytes(bytes);
                break;
            default:
                throw new IOException("Unsupported type: " + dt);
        }
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeInt(-1);
        } else {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            out.writeInt(bytes.length);
            out.write(bytes);
        }
    }

    private static String readString(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) return null;
        byte[] bytes = new byte[len];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static int estimateSize(ColumnBatch batch) {
        return 16 + (int) batch.estimateBytes() + batch.getColumnCount() * 64;
    }
}

package io.github.xinfra.lab.adb.fe.mysql;

import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.fe.coordinator.QueryResult;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.util.ArrayList;
import java.util.List;

public class MysqlResponseBuilder {

    public static List<ByteBuf> buildOk(String message, int sequenceId) {
        List<ByteBuf> packets = new ArrayList<>();
        ByteBuf payload = Unpooled.buffer();
        payload.writeByte(0x00); // OK marker
        MySQLPacket.writeLenEncInt(payload, 0); // affected rows
        MySQLPacket.writeLenEncInt(payload, 0); // last insert id
        MySQLPacket.writeInt2(payload, 0x0002); // status: autocommit
        MySQLPacket.writeInt2(payload, 0); // warnings
        if (message != null && !message.isEmpty()) {
            MySQLPacket.writeLenEncString(payload, message);
        }
        packets.add(HandshakePacket.wrapWithHeader(payload, sequenceId));
        return packets;
    }

    public static List<ByteBuf> buildError(String message, int sequenceId) {
        List<ByteBuf> packets = new ArrayList<>();
        ByteBuf payload = Unpooled.buffer();
        payload.writeByte(0xFF); // ERR marker
        MySQLPacket.writeInt2(payload, 1064); // error code
        payload.writeByte('#');
        MySQLPacket.writeFixedLenString(payload, "42000", 5);
        MySQLPacket.writeLenEncString(payload, message != null ? message : "Unknown error");
        packets.add(HandshakePacket.wrapWithHeader(payload, sequenceId));
        return packets;
    }

    public static List<ByteBuf> buildResultSet(QueryResult result, int sequenceId) {
        List<ByteBuf> packets = new ArrayList<>();
        TableSchema schema = result.getSchema();
        int colCount = schema.getColumnCount();
        int seq = sequenceId;

        ByteBuf colCountPayload = Unpooled.buffer();
        MySQLPacket.writeLenEncInt(colCountPayload, colCount);
        packets.add(HandshakePacket.wrapWithHeader(colCountPayload, seq++));

        for (int i = 0; i < colCount; i++) {
            ByteBuf colDef = Unpooled.buffer();
            MySQLPacket.writeLenEncString(colDef, "def"); // catalog
            MySQLPacket.writeLenEncString(colDef, ""); // schema
            MySQLPacket.writeLenEncString(colDef, ""); // table
            MySQLPacket.writeLenEncString(colDef, ""); // org_table
            MySQLPacket.writeLenEncString(colDef, schema.getColumn(i).getName());
            MySQLPacket.writeLenEncString(colDef, schema.getColumn(i).getName());
            colDef.writeByte(0x0C); // length of fixed fields
            MySQLPacket.writeInt2(colDef, 0x21); // charset utf8
            MySQLPacket.writeInt4(colDef, 255); // column length
            colDef.writeByte(mysqlType(schema.getColumn(i).getDataType()));
            MySQLPacket.writeInt2(colDef, 0); // flags
            colDef.writeByte(0); // decimals
            colDef.writeZero(2); // filler
            packets.add(HandshakePacket.wrapWithHeader(colDef, seq++));
        }

        ByteBuf eof1 = Unpooled.buffer();
        eof1.writeByte(0xFE);
        MySQLPacket.writeInt2(eof1, 0); // warnings
        MySQLPacket.writeInt2(eof1, 0x0002); // status
        packets.add(HandshakePacket.wrapWithHeader(eof1, seq++));

        for (ColumnBatch batch : result.getBatches()) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                ByteBuf rowPayload = Unpooled.buffer();
                for (int c = 0; c < colCount; c++) {
                    ColumnVector vec = batch.getColumn(c);
                    if (vec.isNull(r)) {
                        rowPayload.writeByte(0xFB);
                    } else {
                        MySQLPacket.writeLenEncString(rowPayload, formatValue(vec, r));
                    }
                }
                packets.add(HandshakePacket.wrapWithHeader(rowPayload, seq++));
            }
        }

        ByteBuf eof2 = Unpooled.buffer();
        eof2.writeByte(0xFE);
        MySQLPacket.writeInt2(eof2, 0);
        MySQLPacket.writeInt2(eof2, 0x0002);
        packets.add(HandshakePacket.wrapWithHeader(eof2, seq++));

        return packets;
    }

    private static String formatValue(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case BOOLEAN: return vec.getBoolean(row) ? "1" : "0";
            case INT: case DATE: return String.valueOf(vec.getInt(row));
            case BIGINT: case TIMESTAMP: return String.valueOf(vec.getLong(row));
            case FLOAT: return String.valueOf(vec.getFloat(row));
            case DOUBLE: return String.valueOf(vec.getDouble(row));
            case VARCHAR: return vec.getString(row);
            default: return "";
        }
    }

    private static int mysqlType(DataType type) {
        switch (type) {
            case BOOLEAN: return 0x01;
            case INT: return 0x03;
            case BIGINT: return 0x08;
            case FLOAT: return 0x04;
            case DOUBLE: return 0x05;
            case VARCHAR: return 0x0F;
            case DATE: return 0x0A;
            case TIMESTAMP: return 0x07;
            case DECIMAL: return 0x00;
            default: return 0x0F;
        }
    }
}

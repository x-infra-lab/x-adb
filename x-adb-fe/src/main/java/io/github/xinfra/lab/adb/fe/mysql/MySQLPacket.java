package io.github.xinfra.lab.adb.fe.mysql;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;

public class MySQLPacket {

    public static void writeInt1(ByteBuf buf, int value) {
        buf.writeByte(value & 0xFF);
    }

    public static void writeInt2(ByteBuf buf, int value) {
        buf.writeShortLE(value);
    }

    public static void writeInt3(ByteBuf buf, int value) {
        buf.writeByte(value & 0xFF);
        buf.writeByte((value >> 8) & 0xFF);
        buf.writeByte((value >> 16) & 0xFF);
    }

    public static void writeInt4(ByteBuf buf, int value) {
        buf.writeIntLE(value);
    }

    public static void writeLenEncInt(ByteBuf buf, long value) {
        if (value < 251) {
            buf.writeByte((int) value);
        } else if (value < 65536) {
            buf.writeByte(0xFC);
            buf.writeShortLE((int) value);
        } else if (value < 16777216) {
            buf.writeByte(0xFD);
            writeInt3(buf, (int) value);
        } else {
            buf.writeByte(0xFE);
            buf.writeLongLE(value);
        }
    }

    public static void writeLenEncString(ByteBuf buf, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        writeLenEncInt(buf, bytes.length);
        buf.writeBytes(bytes);
    }

    public static void writeNullTermString(ByteBuf buf, String value) {
        buf.writeBytes(value.getBytes(StandardCharsets.UTF_8));
        buf.writeByte(0);
    }

    public static void writeFixedLenString(ByteBuf buf, String value, int len) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        buf.writeBytes(bytes, 0, Math.min(bytes.length, len));
        for (int i = bytes.length; i < len; i++) {
            buf.writeByte(0);
        }
    }

    public static int readInt1(ByteBuf buf) {
        return buf.readByte() & 0xFF;
    }

    public static int readInt2(ByteBuf buf) {
        return buf.readShortLE() & 0xFFFF;
    }

    public static int readInt3(ByteBuf buf) {
        return (buf.readByte() & 0xFF) | ((buf.readByte() & 0xFF) << 8) | ((buf.readByte() & 0xFF) << 16);
    }

    public static int readInt4(ByteBuf buf) {
        return buf.readIntLE();
    }

    public static long readLenEncInt(ByteBuf buf) {
        int first = buf.readByte() & 0xFF;
        if (first < 251) return first;
        if (first == 0xFC) return buf.readShortLE() & 0xFFFF;
        if (first == 0xFD) return readInt3(buf);
        return buf.readLongLE();
    }

    public static String readLenEncString(ByteBuf buf) {
        int len = (int) readLenEncInt(buf);
        byte[] bytes = new byte[len];
        buf.readBytes(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static String readNullTermString(ByteBuf buf) {
        int start = buf.readerIndex();
        while (buf.readByte() != 0) { }
        int len = buf.readerIndex() - start - 1;
        buf.readerIndex(start);
        byte[] bytes = new byte[len];
        buf.readBytes(bytes);
        buf.readByte();
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static String readFixedLenString(ByteBuf buf, int len) {
        byte[] bytes = new byte[len];
        buf.readBytes(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}

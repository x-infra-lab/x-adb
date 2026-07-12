package io.github.xinfra.lab.adb.fe.editlog;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.zip.CRC32;

public class EditLogEntry {

    private static final int MAGIC = 0x58414442; // "XADB"

    private final long logId;
    private final EditLogOpType opType;
    private final byte[] data;
    private final long timestamp;

    public EditLogEntry(long logId, EditLogOpType opType, byte[] data, long timestamp) {
        this.logId = logId;
        this.opType = opType;
        this.data = data;
        this.timestamp = timestamp;
    }

    public long getLogId() { return logId; }
    public EditLogOpType getOpType() { return opType; }
    public byte[] getData() { return data; }
    public long getTimestamp() { return timestamp; }

    public void writeTo(DataOutputStream out) throws IOException {
        out.writeInt(MAGIC);
        out.writeLong(logId);
        out.writeInt(opType.ordinal());
        out.writeInt(data.length);
        out.write(data);
        out.writeLong(timestamp);

        CRC32 crc = new CRC32();
        crc.update(data);
        out.writeInt((int) crc.getValue());
    }

    public static EditLogEntry readFrom(DataInputStream in) throws IOException {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new IOException("Invalid edit log magic: 0x" + Integer.toHexString(magic));
        }

        long logId = in.readLong();
        int opOrdinal = in.readInt();
        int dataLen = in.readInt();
        byte[] data = new byte[dataLen];
        in.readFully(data);
        long timestamp = in.readLong();
        int storedChecksum = in.readInt();

        CRC32 crc = new CRC32();
        crc.update(data);
        int computedChecksum = (int) crc.getValue();
        if (storedChecksum != computedChecksum) {
            throw new IOException("Checksum mismatch for logId=" + logId);
        }

        EditLogOpType opType = EditLogOpType.fromOrdinal(opOrdinal);
        return new EditLogEntry(logId, opType, data, timestamp);
    }

    public byte[] toBytes() {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(baos);
            writeTo(out);
            out.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize EditLogEntry", e);
        }
    }

    public static EditLogEntry fromBytes(byte[] bytes) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        return readFrom(in);
    }
}

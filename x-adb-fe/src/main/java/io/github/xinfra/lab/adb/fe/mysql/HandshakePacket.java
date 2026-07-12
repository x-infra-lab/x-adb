package io.github.xinfra.lab.adb.fe.mysql;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.security.SecureRandom;
import java.util.concurrent.atomic.AtomicInteger;

public class HandshakePacket {

    private static final int PROTOCOL_VERSION = 10;
    private static final String SERVER_VERSION = "x-adb-1.0.0";
    private static final AtomicInteger CONNECTION_ID_GEN = new AtomicInteger(0);
    private static final SecureRandom RANDOM = new SecureRandom();

    public static ByteBuf build(int sequenceId) {
        byte[] scramble = new byte[8];
        RANDOM.nextBytes(scramble);
        return build(sequenceId, scramble);
    }

    public static ByteBuf build(int sequenceId, byte[] scramble) {
        int connectionId = CONNECTION_ID_GEN.incrementAndGet();
        ByteBuf payload = Unpooled.buffer();

        MySQLPacket.writeInt1(payload, PROTOCOL_VERSION);
        MySQLPacket.writeNullTermString(payload, SERVER_VERSION);
        MySQLPacket.writeInt4(payload, connectionId);
        payload.writeBytes(scramble);
        payload.writeByte(0);

        int capabilityLower = 0xFFFF;
        MySQLPacket.writeInt2(payload, capabilityLower);
        MySQLPacket.writeInt1(payload, 0x21); // utf8_general_ci
        MySQLPacket.writeInt2(payload, 0x0002); // SERVER_STATUS_AUTOCOMMIT

        int capabilityUpper = 0x0000;
        MySQLPacket.writeInt2(payload, capabilityUpper);
        MySQLPacket.writeInt1(payload, 0);
        payload.writeZero(10);

        return wrapWithHeader(payload, sequenceId);
    }

    public static byte[] generateScramble() {
        byte[] scramble = new byte[8];
        RANDOM.nextBytes(scramble);
        return scramble;
    }

    static ByteBuf wrapWithHeader(ByteBuf payload, int sequenceId) {
        int payloadLen = payload.readableBytes();
        ByteBuf packet = Unpooled.buffer(4 + payloadLen);
        MySQLPacket.writeInt3(packet, payloadLen);
        MySQLPacket.writeInt1(packet, sequenceId);
        packet.writeBytes(payload);
        payload.release();
        return packet;
    }
}

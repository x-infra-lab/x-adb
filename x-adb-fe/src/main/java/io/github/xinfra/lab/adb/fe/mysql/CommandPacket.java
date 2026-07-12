package io.github.xinfra.lab.adb.fe.mysql;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;

public class CommandPacket {

    public static final int COM_QUIT = 0x01;
    public static final int COM_INIT_DB = 0x02;
    public static final int COM_QUERY = 0x03;
    public static final int COM_PING = 0x0E;

    private final int command;
    private final String payload;

    public CommandPacket(int command, String payload) {
        this.command = command;
        this.payload = payload;
    }

    public int getCommand() { return command; }
    public String getPayload() { return payload; }

    public static CommandPacket decode(ByteBuf buf) {
        int command = buf.readByte() & 0xFF;
        String payload = "";
        if (buf.readableBytes() > 0) {
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            payload = new String(bytes, StandardCharsets.UTF_8);
        }
        return new CommandPacket(command, payload);
    }
}

package io.github.xinfra.lab.adb.fe.raft;

import io.github.xinfra.lab.adb.fe.coordinator.QueryResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

public class LeaderForwarder {

    private static final Logger LOG = LoggerFactory.getLogger(LeaderForwarder.class);
    private static final int FORWARD_TIMEOUT_MS = 30_000;

    private final FERaftService raftService;
    private int leaderMysqlPort = 3307;

    public LeaderForwarder(FERaftService raftService) {
        this.raftService = raftService;
    }

    public void setLeaderMysqlPort(int port) {
        this.leaderMysqlPort = port;
    }

    public QueryResult forwardToLeader(String sql) {
        String leaderAddr = raftService.getLeaderAddress();
        if (leaderAddr == null) {
            return QueryResult.error("No leader available, cluster may be initializing");
        }

        String host = leaderAddr;
        int colonIdx = leaderAddr.indexOf(':');
        if (colonIdx > 0) {
            host = leaderAddr.substring(0, colonIdx);
        }

        try {
            return forwardViaSocket(host, leaderMysqlPort, sql);
        } catch (Exception e) {
            LOG.warn("Failed to forward to leader at {}:{}: {}", host, leaderMysqlPort, e.getMessage());
            return QueryResult.error("Failed to forward to leader at " + host + ":" + leaderMysqlPort +
                    " - " + e.getMessage());
        }
    }

    private QueryResult forwardViaSocket(String host, int port, String sql) throws Exception {
        try (Socket socket = new Socket()) {
            socket.connect(new java.net.InetSocketAddress(host, port), FORWARD_TIMEOUT_MS);
            socket.setSoTimeout(FORWARD_TIMEOUT_MS);

            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();

            readPacket(in);

            sendHandshakeResponse(out);

            readPacket(in);

            sendQuery(out, sql);

            byte[] response = readPacket(in);
            if (response.length > 0 && response[0] == (byte) 0xFF) {
                int errorCode = (response[1] & 0xFF) | ((response[2] & 0xFF) << 8);
                String errorMsg = new String(response, 9, response.length - 9, StandardCharsets.UTF_8);
                return QueryResult.error(errorMsg);
            }

            return QueryResult.ok("Forwarded to leader successfully");
        }
    }

    private void sendHandshakeResponse(OutputStream out) throws Exception {
        byte[] username = "root".getBytes(StandardCharsets.UTF_8);
        int payloadLen = 4 + 4 + 1 + 23 + username.length + 1 + 1;
        byte[] packet = new byte[4 + payloadLen];
        packet[0] = (byte) (payloadLen & 0xFF);
        packet[1] = (byte) ((payloadLen >> 8) & 0xFF);
        packet[2] = (byte) ((payloadLen >> 16) & 0xFF);
        packet[3] = 1; // sequence id

        ByteBuffer buf = ByteBuffer.wrap(packet, 4, payloadLen).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(0xFFFF);    // capability flags
        buf.putInt(0x01000000); // max packet size
        buf.put((byte) 0x21);  // charset utf8
        buf.position(buf.position() + 23);
        buf.put(username);
        buf.put((byte) 0);
        buf.put((byte) 0);

        out.write(packet);
        out.flush();
    }

    private void sendQuery(OutputStream out, String sql) throws Exception {
        byte[] sqlBytes = sql.getBytes(StandardCharsets.UTF_8);
        int payloadLen = 1 + sqlBytes.length;
        byte[] packet = new byte[4 + payloadLen];
        packet[0] = (byte) (payloadLen & 0xFF);
        packet[1] = (byte) ((payloadLen >> 8) & 0xFF);
        packet[2] = (byte) ((payloadLen >> 16) & 0xFF);
        packet[3] = 0; // sequence id
        packet[4] = 0x03; // COM_QUERY
        System.arraycopy(sqlBytes, 0, packet, 5, sqlBytes.length);
        out.write(packet);
        out.flush();
    }

    private byte[] readPacket(InputStream in) throws Exception {
        byte[] header = new byte[4];
        readFully(in, header);
        int payloadLen = (header[0] & 0xFF) | ((header[1] & 0xFF) << 8) | ((header[2] & 0xFF) << 16);
        byte[] payload = new byte[payloadLen];
        readFully(in, payload);
        return payload;
    }

    private void readFully(InputStream in, byte[] buf) throws Exception {
        int offset = 0;
        while (offset < buf.length) {
            int n = in.read(buf, offset, buf.length - offset);
            if (n < 0) throw new java.io.EOFException("Unexpected end of stream");
            offset += n;
        }
    }

    public boolean isLeader() {
        return raftService.isLeader();
    }

    public boolean isWriteStatement(String stmtType) {
        switch (stmtType) {
            case "CreateDatabase":
            case "DropDatabase":
            case "CreateTable":
            case "DropTable":
            case "InsertStatement":
            case "UpdateStatement":
            case "DeleteStatement":
            case "AnalyzeTable":
            case "TruncateTable":
            case "AlterTable":
                return true;
            default:
                return false;
        }
    }
}

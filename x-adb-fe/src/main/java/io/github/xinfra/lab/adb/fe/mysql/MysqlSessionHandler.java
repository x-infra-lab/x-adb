package io.github.xinfra.lab.adb.fe.mysql;

import io.github.xinfra.lab.adb.fe.coordinator.Coordinator;
import io.github.xinfra.lab.adb.fe.coordinator.QueryResult;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class MysqlSessionHandler extends ChannelInboundHandlerAdapter {

    private static final Logger LOG = LoggerFactory.getLogger(MysqlSessionHandler.class);

    private final Coordinator coordinator;
    private final UserManager userManager;
    private boolean handshakeDone = false;
    private byte[] scramble;
    private String authenticatedUser;

    public MysqlSessionHandler(Coordinator coordinator) {
        this(coordinator, null);
    }

    public MysqlSessionHandler(Coordinator coordinator, UserManager userManager) {
        this.coordinator = coordinator;
        this.userManager = userManager;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        scramble = HandshakePacket.generateScramble();
        ctx.writeAndFlush(HandshakePacket.build(0, scramble));
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf buf = (ByteBuf) msg;
        try {
            if (buf.readableBytes() < 4) return;

            int payloadLen = MySQLPacket.readInt3(buf);
            int sequenceId = MySQLPacket.readInt1(buf);

            if (!handshakeDone) {
                handshakeDone = true;
                if (userManager != null && userManager.isAuthEnabled()) {
                    if (!handleAuth(ctx, buf, payloadLen, sequenceId)) {
                        return;
                    }
                } else {
                    buf.skipBytes(payloadLen);
                    authenticatedUser = "root";
                }
                List<ByteBuf> response = MysqlResponseBuilder.buildOk("", sequenceId + 1);
                for (ByteBuf pkt : response) ctx.write(pkt);
                ctx.flush();
                return;
            }

            CommandPacket cmd = CommandPacket.decode(buf);
            handleCommand(ctx, cmd, sequenceId + 1);
        } finally {
            buf.release();
        }
    }

    private boolean handleAuth(ChannelHandlerContext ctx, ByteBuf buf, int payloadLen, int sequenceId) {
        int startPos = buf.readerIndex();
        try {
            int capabilityFlags = MySQLPacket.readInt4(buf);
            int maxPacketSize = MySQLPacket.readInt4(buf);
            int charset = MySQLPacket.readInt1(buf);
            buf.skipBytes(23);

            String username = MySQLPacket.readNullTermString(buf);
            int authLen = MySQLPacket.readInt1(buf);
            byte[] authResponse = new byte[authLen];
            if (authLen > 0) {
                buf.readBytes(authResponse);
            }

            int remaining = payloadLen - (buf.readerIndex() - startPos);
            if (remaining > 0) buf.skipBytes(remaining);

            if (!userManager.authenticate(username, authResponse, scramble)) {
                LOG.warn("Authentication failed for user '{}' from {}",
                        username, ctx.channel().remoteAddress());
                ByteBuf errPayload = io.netty.buffer.Unpooled.buffer();
                errPayload.writeByte(0xFF);
                MySQLPacket.writeInt2(errPayload, 1045);
                errPayload.writeByte('#');
                MySQLPacket.writeFixedLenString(errPayload, "28000", 5);
                MySQLPacket.writeLenEncString(errPayload,
                        "Access denied for user '" + username + "'");
                ctx.writeAndFlush(HandshakePacket.wrapWithHeader(errPayload, sequenceId + 1));
                ctx.close();
                return false;
            }

            authenticatedUser = username;
            return true;
        } catch (Exception e) {
            buf.readerIndex(startPos);
            buf.skipBytes(payloadLen);
            authenticatedUser = "unknown";
            return true;
        }
    }

    private void handleCommand(ChannelHandlerContext ctx, CommandPacket cmd, int sequenceId) {
        switch (cmd.getCommand()) {
            case CommandPacket.COM_QUIT:
                ctx.close();
                return;

            case CommandPacket.COM_PING:
                writeAndFlush(ctx, MysqlResponseBuilder.buildOk("", sequenceId));
                return;

            case CommandPacket.COM_INIT_DB:
                try {
                    coordinator.getCatalog().getDatabase(cmd.getPayload());
                    coordinator.setCurrentDatabase(cmd.getPayload());
                    writeAndFlush(ctx, MysqlResponseBuilder.buildOk("", sequenceId));
                } catch (Exception e) {
                    writeAndFlush(ctx, MysqlResponseBuilder.buildError(e.getMessage(), sequenceId));
                }
                return;

            case CommandPacket.COM_QUERY:
                executeQuery(ctx, cmd.getPayload(), sequenceId);
                return;

            default:
                writeAndFlush(ctx, MysqlResponseBuilder.buildError("Unsupported command: " + cmd.getCommand(), sequenceId));
        }
    }

    private void executeQuery(ChannelHandlerContext ctx, String sql, int sequenceId) {
        try {
            QueryResult result = coordinator.execute(sql);
            if (!result.isSuccess()) {
                writeAndFlush(ctx, MysqlResponseBuilder.buildError(result.getMessage(), sequenceId));
            } else if (result.hasData()) {
                writeAndFlush(ctx, MysqlResponseBuilder.buildResultSet(result, sequenceId));
            } else {
                writeAndFlush(ctx, MysqlResponseBuilder.buildOk(result.getMessage(), sequenceId));
            }
        } catch (Exception e) {
            LOG.error("Query execution error", e);
            writeAndFlush(ctx, MysqlResponseBuilder.buildError(e.getMessage(), sequenceId));
        }
    }

    private void writeAndFlush(ChannelHandlerContext ctx, List<ByteBuf> packets) {
        for (ByteBuf pkt : packets) ctx.write(pkt);
        ctx.flush();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        LOG.error("Connection error", cause);
        ctx.close();
    }
}

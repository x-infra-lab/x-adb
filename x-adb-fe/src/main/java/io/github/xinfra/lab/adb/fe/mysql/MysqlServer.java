package io.github.xinfra.lab.adb.fe.mysql;

import io.github.xinfra.lab.adb.fe.coordinator.Coordinator;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.GlobalEventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class MysqlServer {

    private static final Logger LOG = LoggerFactory.getLogger(MysqlServer.class);
    private static final int DEFAULT_MAX_CONNECTIONS = 1024;

    private final int port;
    private final Coordinator coordinator;
    private final int maxConnections;
    private final UserManager userManager;
    private final AtomicInteger activeConnections = new AtomicInteger(0);
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final ChannelGroup allChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    public MysqlServer(int port, Coordinator coordinator) {
        this(port, coordinator, DEFAULT_MAX_CONNECTIONS, null);
    }

    public MysqlServer(int port, Coordinator coordinator, int maxConnections, UserManager userManager) {
        this.port = port;
        this.coordinator = coordinator;
        this.maxConnections = maxConnections;
        this.userManager = userManager;
    }

    public void start() throws InterruptedException {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        if (shuttingDown.get()) {
                            ch.close();
                            return;
                        }
                        if (activeConnections.get() >= maxConnections) {
                            LOG.warn("Max connections ({}) reached, rejecting connection from {}",
                                    maxConnections, ch.remoteAddress());
                            ch.close();
                            return;
                        }
                        activeConnections.incrementAndGet();
                        allChannels.add(ch);
                        ch.closeFuture().addListener(f -> activeConnections.decrementAndGet());
                        ch.pipeline().addLast(new MysqlSessionHandler(coordinator, userManager));
                    }
                });

        serverChannel = bootstrap.bind(port).sync().channel();
        LOG.info("MySQL server started on port {} (maxConnections={})", port, maxConnections);
    }

    public void stop() {
        shuttingDown.set(true);
        if (serverChannel != null) {
            serverChannel.close();
        }
        LOG.info("Waiting for {} active connections to drain...", activeConnections.get());
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(0, 30, TimeUnit.SECONDS);
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        }
        LOG.info("MySQL server stopped");
    }

    public int getPort() { return port; }
    public int getActiveConnections() { return activeConnections.get(); }
    public boolean isShuttingDown() { return shuttingDown.get(); }
}

package site.elven.remoting.netty;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.common.ThreadFactoryImpl;
import site.elven.remoting.exception.RemotingConnectException;
import site.elven.remoting.netty.codec.RemotingCommandDecoder;
import site.elven.remoting.netty.codec.RemotingCommandEncoder;
import site.elven.remoting.netty.handler.NettyConnectManageHandler;
import site.elven.remoting.netty.handler.NettyServerHandler;

import java.net.InetSocketAddress;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

public class NettyRemotingServer extends NettyRemotingAbstract implements RemotingServer {
    private final ServerBootstrap serverBootstrap = new ServerBootstrap();
    private final EventLoopGroup eventLoopGroupBoss;
    private final EventLoopGroup eventLoopGroupWorker;
    private final NettyServerConfig serverConfig;
    private ChannelEventListener channelEventListener;
    private Channel serverChannel;

    /** 当前已连接的 client channel 表 */
    private final ConcurrentHashMap<ChannelId, Channel> channels = new ConcurrentHashMap<>();

    public NettyRemotingServer(NettyServerConfig serverConfig) {
        super(serverConfig);
        this.serverConfig = serverConfig;
        this.eventLoopGroupBoss = new MultiThreadIoEventLoopGroup(
                1,
                new ThreadFactoryImpl("NettyNIOBoss_"),
                NioIoHandler.newFactory());
        this.eventLoopGroupWorker = new MultiThreadIoEventLoopGroup(
                serverConfig.getServerWorkerThreads(),
                new ThreadFactoryImpl("NettyServerNIOSelector_"),
                NioIoHandler.newFactory());

    }

    public void setChannelEventListener(ChannelEventListener listener) {
        this.channelEventListener = listener;
    }

    @Override
    public void start() {
        serverBootstrap
                .group(eventLoopGroupBoss, eventLoopGroupWorker)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, false)
                .childOption(ChannelOption.SO_SNDBUF, serverConfig.getSendBufferSize())
                .childOption(ChannelOption.SO_RCVBUF, serverConfig.getReceiveBufferSize())
                .localAddress(new InetSocketAddress(serverConfig.getListenPort()))
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        // 注册到 channels，channel close 时自动移除
                        channels.put(ch.id(), ch);
                        ch.closeFuture().addListener(f -> channels.remove(ch.id()));

                        ch.pipeline()
                                .addLast("decoder", new RemotingCommandDecoder(serverConfig.getMaxFrameLength()))
                                .addLast("encoder", new RemotingCommandEncoder())
                                .addLast("idleStateHandler", new IdleStateHandler(0, 0,
                                        serverConfig.getServerChannelMaxIdleTimeSeconds()))
                                .addLast("connectionManager", new NettyConnectManageHandler(channelEventListener))
                                .addLast("serverHandler", new NettyServerHandler(NettyRemotingServer.this));
                    }
                });
        try {
            serverChannel = serverBootstrap.bind().sync().channel();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("server bind interrupted", e);
        }

        // 启动响应表扫描
        startResponseTableScanner();
    }

    @Override
    public void shutdown() {
        for (Channel ch : channels.values()) {
            ch.close();
        }
        channels.clear();
        if (serverChannel != null) {
            serverChannel.close();
        }
        eventLoopGroupBoss.shutdownGracefully();
        eventLoopGroupWorker.shutdownGracefully();
        shutdownExecutors();
    }

    @Override
    public RemotingCommand invokeSync(Channel channel, RemotingCommand request, long timeoutMillis)
            throws Exception {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be > 0, got " + timeoutMillis);
        }
        if (channel == null || !channel.isActive()) {
            throw new RemotingConnectException("channel not active");
        }
        // 防御检测：确保不能在 EventLoop 线程调用 invokeSync
        if (channel.eventLoop().inEventLoop()) {
            throw new IllegalStateException(
                    "invokeSync cannot be called from EventLoop thread; use invokeAsync");
        }
        return invokeSyncImpl(channel, request, timeoutMillis);
    }

    @Override
    public void invokeAsync(Channel channel, RemotingCommand request, long timeoutMillis,
                            InvokeCallback callback) throws Exception {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be > 0, got " + timeoutMillis);
        }
        if (channel == null || !channel.isActive()) {
            throw new RemotingConnectException("channel not active");
        }
        // 信号量和发送逻辑都在父类
        invokeAsyncImpl(channel, request, timeoutMillis, callback);
    }

    @Override
    public void invokeOneway(Channel channel, RemotingCommand request, long timeoutMillis) throws Exception {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be > 0, got " + timeoutMillis);
        }
        if (channel == null || !channel.isActive()) {
            throw new RemotingConnectException("channel not active");
        }
        invokeOnewayImpl(channel, request, timeoutMillis);   // 父类，默认 3s 信号量等待
    }

    @Override
    public Collection<Channel> getChannels() {
        return Collections.unmodifiableCollection(channels.values());
    }

    @Override
    public void forEachChannel(Consumer<Channel> action) {
        channels.values().forEach(action);
    }
}


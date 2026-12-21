package site.elven.remoting.netty;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.common.ThreadFactoryImpl;
import site.elven.remoting.exception.RemotingConnectException;
import site.elven.remoting.exception.RemotingTooMuchRequestException;
import site.elven.remoting.netty.codec.RemotingCommandDecoder;
import site.elven.remoting.netty.codec.RemotingCommandEncoder;
import site.elven.remoting.netty.handler.NettyClientHandler;
import site.elven.remoting.netty.handler.NettyConnectManageHandler;

import java.util.*;
import java.util.concurrent.*;

public class NettyRemotingClient extends NettyRemotingAbstract implements RemotingClient {
    private final NettyClientConfig clientConfig;
    private final Bootstrap bootstrap = new Bootstrap();
    private final EventLoopGroup eventLoopGroupWorker;
    private final ConcurrentHashMap<String, ChannelWrapper> channelTables = new ConcurrentHashMap<>();
    private ChannelEventListener channelEventListener;
    /** 正在进行中的建连任务，用于同一地址的并发建连去重 */
    private final ConcurrentHashMap<String, CompletableFuture<Channel>> connectingTables
            = new ConcurrentHashMap<>();

    /** 预连接专用线程池，避免占用业务线程或 Netty EventLoop */
    private final ExecutorService preConnectExecutor;

    public NettyRemotingClient(NettyClientConfig clientConfig) {
        super(clientConfig);
        this.clientConfig = clientConfig;
        this.eventLoopGroupWorker = new MultiThreadIoEventLoopGroup(
                clientConfig.getClientWorkerThreads(),
                new ThreadFactoryImpl("NettyClientSelector_"),
                NioIoHandler.newFactory());
        this.preConnectExecutor = Executors.newFixedThreadPool(
                Math.max(1, clientConfig.getPreConnectParallelism()),
                new ThreadFactoryImpl("NettyPreConnect_"));
    }

    public void setChannelEventListener(ChannelEventListener listener) {
        this.channelEventListener = listener;
    }

    @Override
    public void start() {
        bootstrap
                .group(eventLoopGroupWorker)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, false)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, clientConfig.getConnectTimeoutMillis())
                .option(ChannelOption.SO_SNDBUF, clientConfig.getClientSocketSndBufSize())
                .option(ChannelOption.SO_RCVBUF, clientConfig.getClientSocketRcvBufSize())
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast("decoder", new RemotingCommandDecoder(clientConfig.getMaxFrameLength()))
                                .addLast("encoder", new RemotingCommandEncoder())
                                .addLast("idleStateHandler", new IdleStateHandler(0, 0,
                                        clientConfig.getClientChannelMaxIdleTimeSeconds()))
                                .addLast("connectionManager", new NettyConnectManageHandler(channelEventListener))
                                .addLast("clientHandler", new NettyClientHandler(NettyRemotingClient.this));
                    }
                });

        // 启动响应表扫描
        startResponseTableScanner();
    }

    @Override
    public void shutdown() {
        channelTables.values().forEach(ChannelWrapper::close);
        channelTables.clear();
        preConnectExecutor.shutdown();
        eventLoopGroupWorker.shutdownGracefully();
        shutdownExecutors();
    }

    @Override
    public void preConnect(String addr) throws Exception {
        // 幂等：已连接时 createChannel 内的 isOK 判断直接返回
        createChannel(addr);
    }

    @Override
    public Map<String, Throwable> preConnectAll(Collection<String> addrs) {
        if (addrs == null || addrs.isEmpty()) {
            return Collections.emptyMap();
        }
        List<Future<Map.Entry<String, Throwable>>> futures = new ArrayList<>(addrs.size());
        for (String addr : addrs) {
            futures.add(preConnectExecutor.submit(() -> {
                try {
                    createChannel(addr);
                    return null;
                } catch (Throwable t) {
                    return new AbstractMap.SimpleEntry<>(addr, t);
                }
            }));
        }
        Map<String, Throwable> failures = new LinkedHashMap<>();
        for (Future<Map.Entry<String, Throwable>> f : futures) {
            try {
                Map.Entry<String, Throwable> entry = f.get();
                if (entry != null) {
                    failures.put(entry.getKey(), entry.getValue());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException e) {
                // 任务本身抛异常，理论上不会走到这里
            }
        }
        return failures;
    }

    @Override
    public RemotingCommand invokeSync(String addr, RemotingCommand request, long timeoutMillis)
            throws Exception {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be > 0, got " + timeoutMillis);
        }
        final Channel channel = getAndCreateChannel(addr);
        if (channel == null || !channel.isActive()) {
            closeChannel(addr, channel);
            throw new RemotingConnectException(addr);
        }
        if (channel.eventLoop().inEventLoop()) {
            throw new IllegalStateException(
                    "invokeSync cannot be called from EventLoop thread; use invokeAsync");
        }
        try {
            return invokeSyncImpl(channel, request, timeoutMillis);
        } catch (Exception e) {
            closeChannel(addr, channel);
            throw e;
        }
    }

    @Override
    public void invokeAsync(String addr, RemotingCommand request, long timeoutMillis,
                            InvokeCallback callback) throws Exception {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be > 0, got " + timeoutMillis);
        }
        // 1. 先获取 / 创建 channel：失败时不占用信号量
        final Channel channel = getAndCreateChannel(addr);
        if (channel == null || !channel.isActive()) {
            closeChannel(addr, channel);
            throw new RemotingConnectException(addr);
        }

        // 2. 信号量与发送逻辑都在 invokeAsyncImpl 内部
        try {
            invokeAsyncImpl(channel, request, timeoutMillis, callback);
        } catch (RemotingTooMuchRequestException e) {
            // 限流失败：channel 本身没问题，不关闭
            throw e;
        } catch (Exception e) {
            // 其他异常：发送失败或 channel 状态异常，关闭后下次重连
            closeChannel(addr, channel);
            throw e;
        }
    }

    @Override
    public void invokeOneway(String addr, RemotingCommand request, long timeoutMillis) throws Exception {
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be > 0, got " + timeoutMillis);
        }
        final Channel channel = getAndCreateChannel(addr);
        if (channel == null || !channel.isActive()) {
            closeChannel(addr, channel);
            throw new RemotingConnectException(addr);
        }
        try {
            invokeOnewayImpl(channel, request, timeoutMillis);   // 父类
        } catch (RemotingTooMuchRequestException e) {
            throw e;   // 限流失败不关 channel
        } catch (Exception e) {
            closeChannel(addr, channel);
            throw e;
        }
    }

    private Channel getAndCreateChannel(final String addr) throws Exception {
        ChannelWrapper cw = channelTables.get(addr);
        if (cw != null && cw.isOK()) {
            return cw.getChannel();
        }
        return createChannel(addr);
    }

    private Channel createChannel(final String addr) throws Exception {
        ChannelWrapper cw = channelTables.get(addr);
        if (cw != null && cw.isOK()) {
            return cw.getChannel();
        }

        // 同一地址的并发建连去重：只有第一个线程真正发起连接，其余等待结果
        CompletableFuture<Channel> newFuture = new CompletableFuture<>();
        CompletableFuture<Channel> existing = connectingTables.putIfAbsent(addr, newFuture);
        if (existing != null) {
            try {
                return existing.get(clientConfig.getConnectTimeoutMillis(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException | ExecutionException e) {
                throw new RemotingConnectException(addr);
            }
        }

        try {
            Channel channel = doConnect(addr);
            ChannelWrapper wrapper = new ChannelWrapper(channel);

            // 用 CAS 循环替换失效条目，避免 putIfAbsent 静默失败
            while (true) {
                ChannelWrapper prev = channelTables.get(addr);
                if (prev != null && prev.isOK()) {
                    // 并发下已有可用连接，关闭新建的
                    channel.close();
                    newFuture.complete(prev.getChannel());
                    return prev.getChannel();
                }
                boolean written;
                if (prev == null) {
                    written = channelTables.putIfAbsent(addr, wrapper) == null;
                } else {
                    // 旧条目失效，CAS 替换；失败说明有人并发改了，重试
                    written = channelTables.replace(addr, prev, wrapper);
                }
                if (written) {
                    channel.closeFuture().addListener(f -> channelTables.remove(addr, wrapper));
                    newFuture.complete(channel);
                    return channel;
                }
            }
        } catch (Exception e) {
            newFuture.completeExceptionally(e);
            throw e;
        } finally {
            connectingTables.remove(addr, newFuture);
        }
    }

    private Channel doConnect(final String addr) throws Exception {
        String[] hostPort = addr.split(":");
        String host = hostPort[0];
        int port = Integer.parseInt(hostPort[1]);

        ChannelFuture channelFuture = bootstrap.connect(host, port);
        if (!channelFuture.awaitUninterruptibly(clientConfig.getConnectTimeoutMillis(), TimeUnit.MILLISECONDS)) {
            throw new RemotingConnectException(addr);
        }
        if (channelFuture.isSuccess()) {
            return channelFuture.channel();
        }
        throw new RemotingConnectException(addr);
    }

    private void closeChannel(final String addr, final Channel channel) {
        if (channel == null) return;
        ChannelWrapper cw = channelTables.get(addr);
        if (cw != null && cw.getChannel() == channel) {
            // 只有 value 匹配才移除
            channelTables.remove(addr, cw);
            cw.close();
        } else {
            channel.close();
        }
    }
}
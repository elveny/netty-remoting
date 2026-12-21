package site.elven.remoting.netty;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import site.elven.remoting.common.Pair;
import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.common.ThreadFactoryImpl;
import site.elven.remoting.exception.RemotingException;
import site.elven.remoting.exception.RemotingTimeoutException;
import site.elven.remoting.exception.RemotingTooMuchRequestException;
import site.elven.remoting.protocol.RemotingSysResponseCode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class NettyRemotingAbstract {
    private static final Logger log = LoggerFactory.getLogger(NettyRemotingAbstract.class);

    protected final Semaphore semaphoreOneway;
    protected final Semaphore semaphoreAsync;

    protected final ConcurrentHashMap<Integer, Pair<NettyRequestProcessor, ExecutorService>> processorTable
            = new ConcurrentHashMap<>(64);
    protected Pair<NettyRequestProcessor, ExecutorService> defaultRequestProcessor;

    protected final ConcurrentHashMap<Integer, ResponseFuture> responseTable
            = new ConcurrentHashMap<>(256);

    protected final ExecutorService publicExecutor;
    protected final ExecutorService callbackExecutor;

    protected final AtomicBoolean stopping = new AtomicBoolean(false);

    /** 响应表扫描定时器，client 和 server 共用 */
    protected final Timer timer = new HashedWheelTimer(
            new ThreadFactoryImpl("NettyResponseScanner_"),
            1, TimeUnit.SECONDS, 12);

    protected NettyRemotingAbstract(NettyRemotingConfig config) {
        if (config.getCallbackThreads() <= 0) {
            throw new IllegalArgumentException(
                    "callbackThreads must be > 0, got " + config.getCallbackThreads());
        }
        this.semaphoreOneway = new Semaphore(1024, true);
        this.semaphoreAsync = new Semaphore(1024, true);
        this.publicExecutor = Executors.newFixedThreadPool(4,
                new ThreadFactoryImpl("NettyPublicExecutor_"));
        this.callbackExecutor = createCallbackExecutor(
                config.getCallbackThreads(),
                config.getCallbackQueueCapacity()
        );
    }

    /**
     * 创建 callbackExecutor：
     * - queueCapacity > 0：有界队列 + 默认 AbortPolicy（拒绝时由 executeInvokeCallback 降级同步执行）
     * - queueCapacity <= 0：无界队列（Executors.newFixedThreadPool 的经典写法，不建议生产用）
     */
    protected static ExecutorService createCallbackExecutor(int threads, int queueCapacity) {
        ThreadFactory tf = new ThreadFactoryImpl("NettyCallbackExecutor_");
        if (queueCapacity <= 0) {
            return Executors.newFixedThreadPool(threads, tf);
        }
        return new ThreadPoolExecutor(
                threads, threads,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(queueCapacity),
                tf
                // 使用默认 AbortPolicy：队列满时 submit 抛 RejectedExecutionException，
                // 由 executeInvokeCallback 的 catch 降级同步执行并打日志/指标
        );
    }

    public void registerProcessor(int requestCode, NettyRequestProcessor processor, ExecutorService executor) {
        ExecutorService executorThis = executor == null ? publicExecutor : executor;
        processorTable.put(requestCode, new Pair<>(processor, executorThis));
    }

    public void registerDefaultProcessor(NettyRequestProcessor processor, ExecutorService executor) {
        ExecutorService executorThis = executor == null ? publicExecutor : executor;
        defaultRequestProcessor = new Pair<>(processor, executorThis);
    }

    public void processMessageReceived(ChannelHandlerContext ctx, RemotingCommand msg) {
        if (msg == null) return;
        if (msg.isResponseType()) {
            processResponseCommand(ctx, msg);
        } else {
            processRequestCommand(ctx, msg);
        }
    }

    protected void processRequestCommand(final ChannelHandlerContext ctx, final RemotingCommand cmd) {
        final Pair<NettyRequestProcessor, ExecutorService> matched = processorTable.get(cmd.getCode());
        final Pair<NettyRequestProcessor, ExecutorService> pair = matched != null ? matched : defaultRequestProcessor;

        if (pair == null) {
            if (!cmd.isOnewayRPC()) {
                RemotingCommand response = RemotingCommand.createResponseCommand(
                        RemotingSysResponseCode.REQUEST_CODE_NOT_SUPPORTED,
                        "request code " + cmd.getCode() + " not supported", cmd.getOpaque());
                ctx.writeAndFlush(response);
            }
            return;
        }

        Runnable run = () -> {
            try {
                RemotingCommand response = pair.getObject1().processRequest(ctx, cmd);
                if (!cmd.isOnewayRPC()) {
                    if (response != null) {
                        response.setOpaque(cmd.getOpaque());
                        response.markResponseType();
                        try {
                            ctx.writeAndFlush(response);
                        } catch (Throwable e) {
                            log.error("process request over, but response failed", e);
                        }
                    } else {
                        // Processor 返回 null，client 会一直等到超时
                        log.warn("processor {} returned null response for code={}, opaque={}, client will timeout",
                                pair.getObject1().getClass().getSimpleName(), cmd.getCode(), cmd.getOpaque());
                    }
                }
            } catch (Throwable e) {
                log.error("process request exception", e);
                if (!cmd.isOnewayRPC()) {
                    RemotingCommand response = RemotingCommand.createResponseCommand(
                            RemotingSysResponseCode.SYSTEM_ERROR, "internal error", cmd.getOpaque());
                    ctx.writeAndFlush(response);
                }
            }
        };

        try {
            pair.getObject2().submit(run);
        } catch (RejectedExecutionException e) {
            if (!cmd.isOnewayRPC()) {
                RemotingCommand response = RemotingCommand.createResponseCommand(
                        RemotingSysResponseCode.SYSTEM_BUSY, "too many requests", cmd.getOpaque());
                ctx.writeAndFlush(response);
            }
        }
    }

    protected void processResponseCommand(ChannelHandlerContext ctx, RemotingCommand cmd) {
        final int opaque = cmd.getOpaque();
        final ResponseFuture responseFuture = responseTable.get(opaque);
        if (responseFuture != null) {
            responseTable.remove(opaque);
            try {
                responseFuture.setResponseCommand(cmd);
                if (responseFuture.getInvokeCallback() != null) {
                    executeInvokeCallback(responseFuture);
                } else {
                    responseFuture.putResponse(cmd);
                }
            } finally {
                // 幂等释放：callback 执行完/失败/拒绝、同步 putResponse 都覆盖
                // 也覆盖 executeInvokeCallback 内部抛异常的情况
                responseFuture.release();
            }
        } else {
            log.warn("get response command failed, responseFuture is null, opaque={}", opaque);
        }
    }

    protected void executeInvokeCallback(final ResponseFuture responseFuture) {
        ExecutorService callbackExecutor = getCallbackExecutor();
        // callbackExecutor 为 null 时降级到 IO 线程同步执行，作为 override 的逃生口
        if (callbackExecutor != null) {
            try {
                callbackExecutor.submit(() -> {
                    try {
                        responseFuture.executeInvokeCallback();
                    } finally {
                        responseFuture.release();
                    }
                });
            } catch (RejectedExecutionException e) {
                // 线程池拒绝：降级同步执行 callback，保证通知到位 + 信号量释放
                log.warn("callbackExecutor rejected, fallback to sync execution", e);
                try {
                    responseFuture.executeInvokeCallback();
                } catch (Throwable t) {
                    log.warn("sync callback failed", t);
                } finally {
                    responseFuture.release();
                }
            }
        } else {
            try {
                responseFuture.executeInvokeCallback();
            } catch (Throwable t) {
                log.warn("execute callback error", t);
            } finally {
                responseFuture.release();
            }
        }
    }

    protected RemotingCommand invokeSyncImpl(Channel channel, RemotingCommand request,
                                           long timeoutMillis) throws Exception {
        final int opaque = request.getOpaque();
        try {
            final ResponseFuture responseFuture = new ResponseFuture(channel, opaque, timeoutMillis, null, null);
            responseTable.put(opaque, responseFuture);
            channel.writeAndFlush(request).addListener((ChannelFutureListener) future -> {
                if (future.isSuccess()) {
                    responseFuture.setSendRequestOK(true);
                } else {
                    responseFuture.setSendRequestOK(false);
                    responseTable.remove(opaque);
                    responseFuture.setCause(future.cause());
                    responseFuture.putResponse(null);
                }
            });
            RemotingCommand responseCommand = responseFuture.waitResponse(timeoutMillis);
            if (responseCommand == null) {
                if (responseFuture.isSendRequestOK()) {
                    throw new RemotingTimeoutException(timeoutMillis);
                } else {
                    throw new RemotingException("send request failed: " + responseFuture.getCause());
                }
            }
            return responseCommand;
        } finally {
            responseTable.remove(opaque);
        }
    }

    /**
     * 异步调用核心逻辑：信号量获取 + 发送 + 失败清理。
     * client 和 server 共用，信号量生命周期只在这里管理。
     */
    protected void invokeAsyncImpl(final Channel channel,
                                   final RemotingCommand request,
                                   final long timeoutMillis,
                                   final InvokeCallback invokeCallback) throws Exception {
        // 1. 获取信号量：失败直接抛，未占用任何资源
        boolean acquired = semaphoreAsync.tryAcquire(timeoutMillis, TimeUnit.MILLISECONDS);
        if (!acquired) {
            throw new RemotingTooMuchRequestException("invokeAsync too many requests");
        }

        // 2. 信号量已持有，后续任何路径失败都要保证 release
        final int opaque = request.getOpaque();
        final ResponseFuture responseFuture =
                new ResponseFuture(channel, opaque, timeoutMillis, invokeCallback, semaphoreAsync);
        responseTable.put(opaque, responseFuture);

        try {
            channel.writeAndFlush(request).addListener((ChannelFutureListener) future -> {
                if (future.isSuccess()) {
                    responseFuture.setSendRequestOK(true);
                } else {
                    // 写失败：listener 负责 release
                    responseFuture.setSendRequestOK(false);
                    responseTable.remove(opaque);
                    responseFuture.setCause(future.cause());
                    responseFuture.putResponse(null);
                    try {
                        responseFuture.executeInvokeCallback();
                    } catch (Throwable ignored) {
                    } finally {
                        responseFuture.release();
                    }
                }
            });
        } catch (Exception e) {
            responseTable.remove(opaque);
            responseFuture.setCause(e);
            responseFuture.putResponse(null);
            responseFuture.release();
            throw e;
        } catch (Throwable t) {
            responseTable.remove(opaque);
            responseFuture.setCause(t);
            responseFuture.putResponse(null);
            responseFuture.release();
            throw new RuntimeException("invokeAsyncImpl unexpected error", t);
        }
    }

    /** 单向调用核心逻辑 */
    protected void invokeOnewayImpl(final Channel channel,
                                    final RemotingCommand request,
                                    final long timeoutMillis) throws Exception {
        boolean acquired = semaphoreOneway.tryAcquire(timeoutMillis, TimeUnit.MILLISECONDS);
        if (!acquired) {
            throw new RemotingTooMuchRequestException(
                    "invokeOneway fast failed for opaque=" + request.getOpaque());
        }
        try {
            request.markOnewayRPC();
            channel.writeAndFlush(request).addListener((ChannelFutureListener) future -> {
                if (!future.isSuccess()) {
                    // oneway 没有响应，失败只能记日志
                    System.err.println("invokeOneway failed, addr=" + channel.remoteAddress()
                            + ", cause=" + future.cause());
                }
            });
        } finally {
            // writeAndFlush 已提交给 EventLoop，信号量可以立即释放；
            // 如果业务需要"真正写出去"后才释放，改成在 listener 中 release
            semaphoreOneway.release();
        }
    }

    protected ExecutorService getCallbackExecutor() {
        return callbackExecutor;
    }

    public void scanResponseTable() {
        final List<ResponseFuture> expired = new ArrayList<>();
        for (Map.Entry<Integer, ResponseFuture> next : responseTable.entrySet()) {
            ResponseFuture rep = next.getValue();
            if ((rep.getBeginTimestamp() + rep.getTimeoutMillis() + 1000) <= System.currentTimeMillis()) {
                if (responseTable.remove(next.getKey(), rep)) {
                    rep.setCause(new RemotingTimeoutException(rep.getTimeoutMillis()));
                    rep.putResponse(null);
                    expired.add(rep);
                }
            }
        }
        for (ResponseFuture rep : expired) {
            try {
                if (rep.getInvokeCallback() != null) {
                    executeInvokeCallback(rep);   // callback 会收到 null response + 超时 cause
                } else {
                    rep.release();                 // sync 调用没有 callback，直接释放
                }
            } catch (Throwable e) {
                log.warn("scanResponseTable executeInvokeCallback error", e);
            }
        }
    }

    public void shutdownExecutors() {
        stopping.set(true);
        timer.stop();
        clearResponseTable();
        publicExecutor.shutdown();
        callbackExecutor.shutdown();
    }

    /**
     * 清理 responseTable 里所有在途请求，给业务 callback 最后一次执行机会。
     * shutdown 时调用，避免信号量泄漏和 callback 丢失。
     */
    protected void clearResponseTable() {
        if (responseTable.isEmpty()) {
            return;
        }
        int count = responseTable.size();
        log.warn("clearing {} in-flight requests on shutdown, "
                + "consider graceful shutdown with drain period", count);
        for (Map.Entry<Integer, ResponseFuture> entry : responseTable.entrySet()) {
            ResponseFuture rep = entry.getValue();
            rep.setCause(new RemotingException("endpoint shutdown"));
            rep.putResponse(null);
            if (rep.getInvokeCallback() != null) {
                try {
                    executeInvokeCallback(rep);
                } catch (Throwable e) {
                    log.warn("shutdown cleanup callback error", e);
                }
            } else {
                rep.release();
            }
        }
        responseTable.clear();
    }

    /**
     * 启动 responseTable 的定时扫描：每秒扫一次超时项。
     * 必须在 start() 里调用（client 和 server 都要）。
     */
    protected void startResponseTableScanner() {
        timer.newTimeout(new TimerTask() {
            @Override
            public void run(Timeout timeout) {
                try {
                    scanResponseTable();
                } finally {
                    if (!stopping.get()) {
                        timer.newTimeout(this, 1, TimeUnit.SECONDS);
                    }
                }
            }
        }, 1, TimeUnit.SECONDS);
    }

}

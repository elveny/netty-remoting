package site.elven.remoting.netty;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import site.elven.remoting.common.RemotingCommand;

import java.util.Map;
import java.util.concurrent.ExecutorService;

/**
 * 面向"客户端只连一个固定服务端"场景的门面。
 * 启动时自动预连接默认地址，调用时不需要再传 addr。
 *
 * 需要多地址调用时，直接用底层的 NettyRemotingClient。
 */
public class SimpleRemotingClient implements RemotingClient {
    private static final Logger log = LoggerFactory.getLogger(SimpleRemotingClient.class);

    private final NettyRemotingClient delegate;
    private final String defaultAddr;

    public SimpleRemotingClient(NettyClientConfig config, String defaultAddr) {
        if (defaultAddr == null || defaultAddr.isEmpty()) {
            throw new IllegalArgumentException("defaultAddr must not be empty");
        }
        this.defaultAddr = defaultAddr;
        this.delegate = new NettyRemotingClient(config);
    }

    public String getDefaultAddr() {
        return defaultAddr;
    }

    @Override
    public void start() {
        delegate.start();
        try {
            delegate.preConnect(defaultAddr);
        } catch (Exception e) {
            log.warn("preConnect to {} failed on start, will retry on first invoke: {}",
                    defaultAddr, e.getMessage());
        }
    }

    @Override
    public void shutdown() {
        delegate.shutdown();
    }

    @Override
    public void registerProcessor(int requestCode, NettyRequestProcessor processor, ExecutorService executor) {
        delegate.registerProcessor(requestCode, processor, executor);
    }

    @Override
    public void registerDefaultProcessor(NettyRequestProcessor processor, ExecutorService executor) {
        delegate.registerDefaultProcessor(processor, executor);
    }

    // ---- 核心便利方法：不需要传 addr ----

    public RemotingCommand invokeSync(RemotingCommand request, long timeoutMillis) throws Exception {
        return delegate.invokeSync(defaultAddr, request, timeoutMillis);
    }

    public void invokeAsync(RemotingCommand request, long timeoutMillis,
                            InvokeCallback callback) throws Exception {
        delegate.invokeAsync(defaultAddr, request, timeoutMillis, callback);
    }

    public void invokeOneway(RemotingCommand request, long timeoutMillis) throws Exception {
        delegate.invokeOneway(defaultAddr, request, timeoutMillis);
    }

    /** 重新预连接默认地址，用于断线恢复或周期性保活 */
    public void reconnect() throws Exception {
        delegate.preConnect(defaultAddr);
    }

    // ---- RemotingClient 接口方法：委托，允许复用同进程其他地址 ----

    @Override
    public void preConnect(String addr) throws Exception {
        delegate.preConnect(addr);
    }

    @Override
    public Map<String, Throwable> preConnectAll(java.util.Collection<String> addrs) {
        return delegate.preConnectAll(addrs);
    }

    @Override
    public RemotingCommand invokeSync(String addr, RemotingCommand request, long timeoutMillis)
            throws Exception {
        return delegate.invokeSync(addr, request, timeoutMillis);
    }

    @Override
    public void invokeAsync(String addr, RemotingCommand request, long timeoutMillis,
                            InvokeCallback callback) throws Exception {
        delegate.invokeAsync(addr, request, timeoutMillis, callback);
    }

    @Override
    public void invokeOneway(String addr, RemotingCommand request, long timeoutMillis)
            throws Exception {
        delegate.invokeOneway(addr, request, timeoutMillis);
    }
}

package site.elven.remoting.netty;

import site.elven.remoting.common.RemotingCommand;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ExecutorService;

public interface RemotingClient {
    void start();
    void shutdown();
    /** 注册处理服务端推送请求的 Processor */
    void registerProcessor(int requestCode, NettyRequestProcessor processor, ExecutorService executor);

    /** 注册默认 Processor，code 未命中时兜底 */
    void registerDefaultProcessor(NettyRequestProcessor processor, ExecutorService executor);
    /**
     * 显式预连接指定地址。幂等：已连接直接返回。
     * 失败抛出 RemotingConnectException。
     */
    void preConnect(String addr) throws Exception;

    /**
     * 并行预连接多个地址。返回失败的地址及原因，空 Map 表示全部成功。
     * 单个地址失败不影响其他地址。
     */
    Map<String, Throwable> preConnectAll(Collection<String> addrs);
    RemotingCommand invokeSync(String addr, RemotingCommand request, long timeoutMillis) throws Exception;
    void invokeAsync(String addr, RemotingCommand request, long timeoutMillis, InvokeCallback callback) throws Exception;
    void invokeOneway(String addr, RemotingCommand request, long timeoutMillis) throws Exception;
}

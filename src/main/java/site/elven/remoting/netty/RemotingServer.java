package site.elven.remoting.netty;

import io.netty.channel.Channel;
import site.elven.remoting.common.RemotingCommand;

import java.util.Collection;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;

public interface RemotingServer {
    void start();
    void shutdown();
    void registerProcessor(int requestCode, NettyRequestProcessor processor, ExecutorService executor);
    void registerDefaultProcessor(NettyRequestProcessor processor, ExecutorService executor);
    /** 主动向指定 channel 发请求并等待响应 */
    RemotingCommand invokeSync(Channel channel, RemotingCommand request, long timeoutMillis) throws Exception;

    void invokeAsync(Channel channel, RemotingCommand request, long timeoutMillis,
                     InvokeCallback callback) throws Exception;

    /** 主动向指定 channel 发请求，不等待响应 */
    void invokeOneway(Channel channel, RemotingCommand request, long timeoutMillis) throws Exception;

    /** 获取当前所有已连接的 client channel（快照） */
    Collection<Channel> getChannels();

    /** 遍历所有已连接 channel，用于管理接口批量推送 */
    void forEachChannel(Consumer<Channel> action);
}

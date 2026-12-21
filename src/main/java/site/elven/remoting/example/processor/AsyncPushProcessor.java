package site.elven.remoting.example.processor;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRemotingServer;
import site.elven.remoting.netty.NettyRequestProcessor;
import site.elven.remoting.protocol.RemotingSysRequestCode;
import io.netty.channel.ChannelHandlerContext;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 收到业务请求后，返回响应，然后异步向 client 推送 REQUEST_RECONNECT。
 * 与 TriggerReconnectProcessor 的区别是：这里用 invokeAsync，不阻塞当前线程。
 */
public class AsyncPushProcessor implements NettyRequestProcessor {
    private final NettyRemotingServer server;
    private final AtomicBoolean triggered = new AtomicBoolean(false);

    public AsyncPushProcessor(NettyRemotingServer server) {
        this.server = server;
    }

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody("triggered-async".getBytes(StandardCharsets.UTF_8));

        if (triggered.compareAndSet(false, true)) {
            ctx.channel().eventLoop().schedule(() -> {
                try {
                    RemotingCommand pushReq = RemotingCommand.createRequestCommand(
                            RemotingSysRequestCode.REQUEST_RECONNECT, null);
                    pushReq.setBody("server-async-reconnect".getBytes(StandardCharsets.UTF_8));
                    server.invokeAsync(ctx.channel(), pushReq, 3000, future -> {
                        RemotingCommand resp = future.getResponseCommand();
                        if (resp == null) {
                            System.err.println("[Server] async push failed, cause=" + future.getCause());
                        } else {
                            System.out.println("[Server] async push ack: "
                                    + new String(resp.getBody(), StandardCharsets.UTF_8));
                        }
                    });
                } catch (Exception e) {
                    System.err.println("[Server] invokeAsync push failed: " + e.getMessage());
                }
            }, 500, TimeUnit.MILLISECONDS);
        }
        return response;
    }
}

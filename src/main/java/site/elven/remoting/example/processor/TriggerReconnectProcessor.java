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
 * server 处理业务请求，返回响应后主动向当前 channel 推送 REQUEST_RECONNECT。
 */
public class TriggerReconnectProcessor implements NettyRequestProcessor {
    private final NettyRemotingServer server;
    private final AtomicBoolean triggered = new AtomicBoolean(false);

    public TriggerReconnectProcessor(NettyRemotingServer server) {
        this.server = server;
    }

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        System.out.println("[Server] received trigger-reconnect request: "
                + (request.getBody() == null ? "" : new String(request.getBody(), StandardCharsets.UTF_8)));

        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody("will-trigger-reconnect".getBytes(StandardCharsets.UTF_8));

        if (triggered.compareAndSet(false, true)) {
            ctx.channel().eventLoop().schedule(() -> {
                try {
                    RemotingCommand reconnectReq = RemotingCommand.createRequestCommand(
                            RemotingSysRequestCode.REQUEST_RECONNECT, null);
                    reconnectReq.setBody("server-asks-reconnect".getBytes(StandardCharsets.UTF_8));
                    // 用 invokeAsync，不在 EventLoop 线程阻塞
                    server.invokeAsync(ctx.channel(), reconnectReq, 3000, future -> {
                        RemotingCommand resp = future.getResponseCommand();
                        if (resp == null) {
                            System.err.println("[Server] push REQUEST_RECONNECT failed, cause="
                                    + future.getCause());
                        } else {
                            System.out.println("[Server] client ack: "
                                    + new String(resp.getBody(), StandardCharsets.UTF_8));
                        }
                    });
                } catch (Exception e) {
                    System.err.println("[Server] push REQUEST_RECONNECT failed: " + e.getMessage());
                }
            }, 500, TimeUnit.MILLISECONDS);
        }
        return response;
    }
}

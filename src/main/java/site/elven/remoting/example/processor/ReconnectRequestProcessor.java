package site.elven.remoting.example.processor;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRemotingClient;
import site.elven.remoting.netty.NettyRequestProcessor;
import io.netty.channel.ChannelHandlerContext;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * client 收到 REQUEST_RECONNECT 后的处理：
 * 1) 返回响应，让 server 确认指令已收到
 * 2) 延迟关闭当前 channel（确保响应已写回）
 * 3) 延迟重连（避免立即重连打到正在重启的 server）
 */
public class ReconnectRequestProcessor implements NettyRequestProcessor {
    private final NettyRemotingClient client;
    private final long closeDelayMillis;
    private final long reconnectDelayMillis;

    public ReconnectRequestProcessor(NettyRemotingClient client) {
        this(client, 300, 500);
    }

    public ReconnectRequestProcessor(NettyRemotingClient client,
                                     long closeDelayMillis,
                                     long reconnectDelayMillis) {
        this.client = client;
        this.closeDelayMillis = closeDelayMillis;
        this.reconnectDelayMillis = reconnectDelayMillis;
    }

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        System.out.println("[Client] received REQUEST_RECONNECT: "
                + (request.getBody() == null ? "" : new String(request.getBody(), StandardCharsets.UTF_8)));

        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody("client-will-reconnect".getBytes(StandardCharsets.UTF_8));

        // 延迟关闭：确保 processRequest 返回的 response 已经 ctx.writeAndFlush
        ctx.channel().eventLoop().schedule(() -> {
            String addr = ctx.channel().remoteAddress().toString();
            if (addr.startsWith("/")) {
                addr = addr.substring(1);
            }
            System.out.println("[Client] closing channel to " + addr);
            ctx.channel().close();
            System.out.println("[Client] channel closed, remoteAddr " + addr);

            final String reconnectAddr = addr;
            ctx.channel().eventLoop().schedule(() -> {
                try {
                    client.preConnect(reconnectAddr);
                    System.out.println("[Client] reconnected to " + reconnectAddr);
                } catch (Exception e) {
                    System.err.println("[Client] reconnect failed: " + e.getMessage());
                }
            }, reconnectDelayMillis, TimeUnit.MILLISECONDS);
        }, closeDelayMillis, TimeUnit.MILLISECONDS);

        return response;
    }
}
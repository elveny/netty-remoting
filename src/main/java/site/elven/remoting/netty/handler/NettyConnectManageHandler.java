package site.elven.remoting.netty.handler;

import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import site.elven.remoting.netty.ChannelEventListener;

public class NettyConnectManageHandler extends ChannelDuplexHandler {
    private final ChannelEventListener listener;

    public NettyConnectManageHandler(ChannelEventListener listener) {
        this.listener = listener;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        if (listener != null) listener.onChannelConnect(remoteAddr(ctx.channel()), ctx.channel());
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        if (listener != null) listener.onChannelClose(remoteAddr(ctx.channel()), ctx.channel());
        super.channelInactive(ctx);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent event = (IdleStateEvent) evt;
            if (event.state() == IdleState.ALL_IDLE) {
                if (listener != null) listener.onChannelIdle(remoteAddr(ctx.channel()), ctx.channel());
                ctx.close();
            }
        } else {
            super.userEventTriggered(ctx, evt);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        if (listener != null) listener.onChannelException(remoteAddr(ctx.channel()), ctx.channel(), cause);
        super.exceptionCaught(ctx, cause);
    }

    private String remoteAddr(Channel channel) {
        return channel.remoteAddress() == null ? "" : channel.remoteAddress().toString();
    }
}

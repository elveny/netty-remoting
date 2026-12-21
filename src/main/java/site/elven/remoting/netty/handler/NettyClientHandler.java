package site.elven.remoting.netty.handler;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRemotingClient;

public class NettyClientHandler extends SimpleChannelInboundHandler<RemotingCommand> {
    private final NettyRemotingClient remotingClient;

    public NettyClientHandler(NettyRemotingClient remotingClient) {
        this.remotingClient = remotingClient;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RemotingCommand msg) {
        remotingClient.processMessageReceived(ctx, msg);
    }
}

package site.elven.remoting.netty.handler;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRemotingAbstract;

public class NettyServerHandler extends SimpleChannelInboundHandler<RemotingCommand> {
    private final NettyRemotingAbstract remotingAbstract;

    public NettyServerHandler(NettyRemotingAbstract remotingAbstract) {
        this.remotingAbstract = remotingAbstract;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RemotingCommand msg) {
        remotingAbstract.processMessageReceived(ctx, msg);
    }
}

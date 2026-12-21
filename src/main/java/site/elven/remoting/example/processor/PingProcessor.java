package site.elven.remoting.example.processor;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRequestProcessor;
import io.netty.channel.ChannelHandlerContext;

import java.nio.charset.StandardCharsets;

public class PingProcessor implements NettyRequestProcessor {
    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        System.out.println("[Server] PING received");
        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody("pong".getBytes(StandardCharsets.UTF_8));
        return response;
    }
}

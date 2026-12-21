package site.elven.remoting.example.processor;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRequestProcessor;
import io.netty.channel.ChannelHandlerContext;

import java.nio.charset.StandardCharsets;

public class OrderProcessor implements NettyRequestProcessor {
    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        String body = request.getBody() == null ? "" : new String(request.getBody(), StandardCharsets.UTF_8);
        System.out.println("[OrderProcessor] received: " + body);
        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody(("order-ack:" + body).getBytes(StandardCharsets.UTF_8));
        return response;
    }
}

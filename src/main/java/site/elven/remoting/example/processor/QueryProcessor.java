package site.elven.remoting.example.processor;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.netty.NettyRequestProcessor;
import io.netty.channel.ChannelHandlerContext;

import java.nio.charset.StandardCharsets;

public class QueryProcessor implements NettyRequestProcessor {
    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        String body = request.getBody() == null ? "" : new String(request.getBody(), StandardCharsets.UTF_8);
        System.out.println("[QueryProcessor] received: " + body);
        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody(("query-result:" + body).getBytes(StandardCharsets.UTF_8));
        return response;
    }
}

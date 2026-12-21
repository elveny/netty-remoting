package site.elven.remoting.example.main;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.example.processor.OrderProcessor;
import site.elven.remoting.example.processor.QueryProcessor;
import site.elven.remoting.netty.NettyClientConfig;
import site.elven.remoting.netty.NettyRemotingClient;
import site.elven.remoting.netty.NettyRemotingServer;
import site.elven.remoting.netty.NettyServerConfig;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class DefaultDemoMain {
    public static void main(String[] args) throws Exception {
        // server 部分
        NettyServerConfig serverConfig = new NettyServerConfig();
        serverConfig.setListenPort(9876);
        NettyRemotingServer server = new NettyRemotingServer(serverConfig);

        // 注册处理器
        ExecutorService orderExecutor = Executors.newFixedThreadPool(8);
        ExecutorService queryExecutor = Executors.newFixedThreadPool(4);
        server.registerProcessor(1001, new OrderProcessor(), orderExecutor);
        server.registerProcessor(1002, new QueryProcessor(), queryExecutor);
        server.start();
        System.out.println("Server started on port 9876");

        // client部分
        NettyRemotingClient client = new NettyRemotingClient(new NettyClientConfig());
        client.start();

        // 同步请求
        RemotingCommand syncReq = RemotingCommand.createRequestCommand(1001, null);
        syncReq.setBody("order-123".getBytes(StandardCharsets.UTF_8));
        RemotingCommand syncResp = client.invokeSync("127.0.0.1:9876", syncReq, 3000);
        System.out.println("Sync response: " + new String(syncResp.getBody(), StandardCharsets.UTF_8));

        // 异步请求
        RemotingCommand asyncReq = RemotingCommand.createRequestCommand(1002, null);
        asyncReq.setBody("query-456".getBytes(StandardCharsets.UTF_8));
        client.invokeAsync("127.0.0.1:9876", asyncReq, 3000, future -> {
            RemotingCommand r = future.getResponseCommand();
            System.out.println("Async response: " + (r == null ? "null"
                    : new String(r.getBody(), StandardCharsets.UTF_8)));
        });

        // 单向请求
        RemotingCommand onewayReq = RemotingCommand.createRequestCommand(1001, null);
        onewayReq.setBody("oneway-notify".getBytes(StandardCharsets.UTF_8));
        client.invokeOneway("127.0.0.1:9876", onewayReq, 1000);

        Thread.sleep(2000);
        client.shutdown();
        server.shutdown();
        orderExecutor.shutdown();
        queryExecutor.shutdown();
    }
}

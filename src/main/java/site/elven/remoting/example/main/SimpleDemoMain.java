package site.elven.remoting.example.main;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.example.processor.OrderProcessor;
import site.elven.remoting.example.processor.QueryProcessor;
import site.elven.remoting.netty.NettyClientConfig;
import site.elven.remoting.netty.NettyRemotingServer;
import site.elven.remoting.netty.NettyServerConfig;
import site.elven.remoting.netty.SimpleRemotingClient;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * SimpleRemotingClient 示例：
 * 客户端只连一个固定服务端，启动时自动预连接默认地址，调用时无需再传 addr。
 */
public class SimpleDemoMain {

    private static final String SERVER_ADDR = "127.0.0.1:9876";

    public static void main(String[] args) throws Exception {
        // ---------- 1. 启动服务端（与 DemoMain 相同，注册两个业务 Processor） ----------
        NettyServerConfig serverConfig = new NettyServerConfig();
        serverConfig.setListenPort(9876);
        NettyRemotingServer server = new NettyRemotingServer(serverConfig);

        ExecutorService orderExecutor = Executors.newFixedThreadPool(8);
        ExecutorService queryExecutor = Executors.newFixedThreadPool(4);
        server.registerProcessor(1001, new OrderProcessor(), orderExecutor);
        server.registerProcessor(1002, new QueryProcessor(), queryExecutor);
        server.start();
        System.out.println("Server started on port 9876");

        // ---------- 2. 创建 SimpleRemotingClient：构造时传入默认地址 ----------
        SimpleRemotingClient client = new SimpleRemotingClient(
                new NettyClientConfig(), SERVER_ADDR);
        client.start();   // 内部已 preConnect(SERVER_ADDR)
        System.out.println("SimpleClient started, defaultAddr=" + client.getDefaultAddr());

        // ---------- 3. 同步调用：不再传 addr ----------
        RemotingCommand syncReq = RemotingCommand.createRequestCommand(1001, null);
        syncReq.setBody("order-123".getBytes(StandardCharsets.UTF_8));
        RemotingCommand syncResp = client.invokeSync(syncReq, 3000);
        System.out.println("Sync response: "
                + new String(syncResp.getBody(), StandardCharsets.UTF_8));

        // ---------- 4. 异步调用：同样不传 addr ----------
        CountDownLatch asyncLatch = new CountDownLatch(1);
        RemotingCommand asyncReq = RemotingCommand.createRequestCommand(1002, null);
        asyncReq.setBody("query-456".getBytes(StandardCharsets.UTF_8));
        client.invokeAsync(asyncReq, 3000, future -> {
            RemotingCommand r = future.getResponseCommand();
            System.out.println("Async response: " + (r == null ? "null"
                    : new String(r.getBody(), StandardCharsets.UTF_8)));
            asyncLatch.countDown();
        });

        // ---------- 5. 单向调用 ----------
        RemotingCommand onewayReq = RemotingCommand.createRequestCommand(1001, null);
        onewayReq.setBody("oneway-notify".getBytes(StandardCharsets.UTF_8));
        client.invokeOneway(onewayReq, 1000);

        // 等待异步回调完成
        asyncLatch.await(5, TimeUnit.SECONDS);

        // ---------- 6. 可选：需要调用其他地址时，仍可使用带 addr 的重载 ----------
        RemotingCommand otherReq = RemotingCommand.createRequestCommand(1002, null);
        otherReq.setBody("multi-target".getBytes(StandardCharsets.UTF_8));
        // client.invokeSync("127.0.0.1:9877", otherReq, 3000);

        // ---------- 7. 清理 ----------
        client.shutdown();
        server.shutdown();
        orderExecutor.shutdown();
        queryExecutor.shutdown();
    }
}
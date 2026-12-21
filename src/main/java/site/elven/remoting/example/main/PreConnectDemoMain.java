package site.elven.remoting.example.main;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.example.processor.OrderProcessor;
import site.elven.remoting.example.processor.QueryProcessor;
import site.elven.remoting.netty.NettyClientConfig;
import site.elven.remoting.netty.NettyRemotingClient;
import site.elven.remoting.netty.NettyRemotingServer;
import site.elven.remoting.netty.NettyServerConfig;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * preConnect / preConnectAll 示例：
 * 演示启动阶段显式预热连接，以及预连接失败的处理方式。
 */
public class PreConnectDemoMain {

    // 两个真实存在的服务端地址
    private static final String SERVER_A = "127.0.0.1:9876";
    private static final String SERVER_B = "127.0.0.1:9877";
    // 故意给一个不可达地址，演示预连接失败处理
    private static final String UNREACHABLE = "127.0.0.1:19999";

    public static void main(String[] args) throws Exception {
        // ---------- 1. 启动两个服务端（端口 9876 / 9877） ----------
        ExecutorService orderExecutor = Executors.newFixedThreadPool(4);
        ExecutorService queryExecutor = Executors.newFixedThreadPool(4);
        NettyRemotingServer serverA = startServer(9876, "A", orderExecutor, queryExecutor);
        NettyRemotingServer serverB = startServer(9877, "B", orderExecutor, queryExecutor);
        System.out.println("Server A(9876) and Server B(9877) started");

        // ---------- 2. 创建通用客户端 ----------
        NettyClientConfig clientConfig = new NettyClientConfig();
        // 预连接并行度，默认 8；这里调小演示可控并发
        clientConfig.setPreConnectParallelism(4);
        NettyRemotingClient client = new NettyRemotingClient(clientConfig);
        client.start();

        // ---------- 3. 单个地址预连接（幂等，重复调用无副作用） ----------
        System.out.println("--- preConnect single addr ---");
        client.preConnect(SERVER_A);
        client.preConnect(SERVER_A);   // 第二次直接命中 isOK()，不重复建连
        System.out.println("preConnect " + SERVER_A + " OK");

        // ---------- 4. 批量预连接：成功 / 失败都返回，不抛异常 ----------
        System.out.println("--- preConnectAll batch ---");
        Map<String, Throwable> failures = client.preConnectAll(
                Arrays.asList(SERVER_A, SERVER_B, UNREACHABLE));

        if (failures.isEmpty()) {
            System.out.println("all preConnect succeeded");
        } else {
            // 失败的地址进入 failures，业务自行决定：打告警 / 快速失败 / 降级
            failures.forEach((addr, t) ->
                    System.out.println("preConnect failed: " + addr
                            + " -> " + t.getClass().getSimpleName() + ": " + t.getMessage()));
        }

        // ---------- 5. 预连接命中验证：首调无建连延迟 ----------
        System.out.println("--- invoke after preConnect ---");
        RemotingCommand reqA = RemotingCommand.createRequestCommand(1001, null);
        reqA.setBody("ping-A".getBytes(StandardCharsets.UTF_8));
        long t0 = System.currentTimeMillis();
        RemotingCommand respA = client.invokeSync(SERVER_A, reqA, 3000);
        long costA = System.currentTimeMillis() - t0;
        System.out.println("A response: "
                + new String(respA.getBody(), StandardCharsets.UTF_8)
                + " (cost " + costA + "ms)");

        RemotingCommand reqB = RemotingCommand.createRequestCommand(1002, null);
        reqB.setBody("ping-B".getBytes(StandardCharsets.UTF_8));
        long t1 = System.currentTimeMillis();
        RemotingCommand respB = client.invokeSync(SERVER_B, reqB, 3000);
        long costB = System.currentTimeMillis() - t1;
        System.out.println("B response: "
                + new String(respB.getBody(), StandardCharsets.UTF_8)
                + " (cost " + costB + "ms)");

        // ---------- 6. 预连接失败地址：调用时懒连接兜底重试 ----------
        // 预连接失败的地址不在 channelTables 中，
        // 首次 invoke 会通过懒连接重新尝试建连，失败抛 RemotingConnectException
        System.out.println("--- invoke unreachable addr (lazy retry as fallback) ---");
        RemotingCommand reqBad = RemotingCommand.createRequestCommand(1001, null);
        reqBad.setBody("ping-bad".getBytes(StandardCharsets.UTF_8));
        try {
            client.invokeSync(UNREACHABLE, reqBad, 1000);
        } catch (Exception e) {
            System.out.println("invoke unreachable failed as expected: "
                    + e.getClass().getSimpleName());
        }

        // ---------- 7. 模拟断线后重新预热 ----------
        // 实际断线由 IdleStateHandler 空闲超时或网络异常触发，
        // 这里直接 shutdown serverB 模拟服务端下线，再重启并重新预连接
        System.out.println("--- simulate reconnect after server restart ---");
        serverB.shutdown();
        Thread.sleep(500);
        serverB = startServer(9877, "B", orderExecutor, queryExecutor);
        System.out.println("Server B restarted");

        // 断线后 channelTables 中的旧 wrapper 会被 closeFuture 监听器清理，
        // 但残留窗口内 isOK() 可能返回 true，因此显式 preConnect 重建
        Map<String, Throwable> retryFailures = client.preConnectAll(
                Arrays.asList(SERVER_B));
        System.out.println("re-preConnect B failures: " + retryFailures.size());

        RemotingCommand reqB2 = RemotingCommand.createRequestCommand(1002, null);
        reqB2.setBody("ping-B-after-restart".getBytes(StandardCharsets.UTF_8));
        RemotingCommand respB2 = client.invokeSync(SERVER_B, reqB2, 3000);
        System.out.println("B response after restart: "
                + new String(respB2.getBody(), StandardCharsets.UTF_8));

        // ---------- 8. 清理 ----------
        client.shutdown();
        serverA.shutdown();
        serverB.shutdown();
        orderExecutor.shutdown();
        queryExecutor.shutdown();
    }

    private static NettyRemotingServer startServer(int port, String tag, ExecutorService orderExecutor, ExecutorService queryExecutor) {
        NettyServerConfig cfg = new NettyServerConfig();
        cfg.setListenPort(port);
        NettyRemotingServer server = new NettyRemotingServer(cfg);

        server.registerProcessor(1001, new OrderProcessor(), orderExecutor);
        server.registerProcessor(1002, new QueryProcessor(), queryExecutor);
        server.start();
        System.out.println("Server " + tag + " started on port " + port);
        return server;
    }
}

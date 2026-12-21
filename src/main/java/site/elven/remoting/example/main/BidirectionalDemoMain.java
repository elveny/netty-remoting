package site.elven.remoting.example.main;

import site.elven.remoting.common.RemotingCommand;
import site.elven.remoting.example.processor.PingProcessor;
import site.elven.remoting.example.processor.ReconnectRequestProcessor;
import site.elven.remoting.example.processor.TriggerReconnectProcessor;
import site.elven.remoting.netty.NettyClientConfig;
import site.elven.remoting.netty.NettyRemotingClient;
import site.elven.remoting.netty.NettyRemotingServer;
import site.elven.remoting.netty.NettyServerConfig;
import site.elven.remoting.protocol.RemotingSysRequestCode;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 双向通信演示：
 * 1) client 发业务请求给 server
 * 2) server 返回响应后，主动向 client 推送 REQUEST_RECONNECT
 * 3) client 处理 REQUEST_RECONNECT：响应 -> 关闭 channel -> 重连
 * 4) client 再次发请求验证连接可用
 */
public class BidirectionalDemoMain {

    private static final String SERVER_ADDR = "127.0.0.1:9876";
    private static final int CODE_TRIGGER_RECONNECT = 3001;
    private static final int CODE_PING = 3002;

    public static void main(String[] args) throws Exception {
        // ---------- 1. 启动 Server ----------
        NettyServerConfig serverConfig = new NettyServerConfig();
        serverConfig.setListenPort(9876);
        NettyRemotingServer server = new NettyRemotingServer(serverConfig);

        ExecutorService serverExecutor = Executors.newFixedThreadPool(4);
        server.registerProcessor(CODE_TRIGGER_RECONNECT,
                new TriggerReconnectProcessor(server), serverExecutor);
        server.registerProcessor(CODE_PING, new PingProcessor(), serverExecutor);
        server.start();
        System.out.println("Server started on port 9876");

        // ---------- 2. 启动 Client，注册 REQUEST_RECONNECT processor ----------
        NettyRemotingClient client = new NettyRemotingClient(new NettyClientConfig());
        ExecutorService clientExecutor = Executors.newFixedThreadPool(4);
        client.registerProcessor(RemotingSysRequestCode.REQUEST_RECONNECT,
                new ReconnectRequestProcessor(client), clientExecutor);
        client.start();
        client.preConnect(SERVER_ADDR);
        System.out.println("Client started and preConnect OK\n");

        // ---------- 3. 触发 server 推送 REQUEST_RECONNECT ----------
        System.out.println("--- client sends trigger-reconnect ---");
        RemotingCommand req = RemotingCommand.createRequestCommand(CODE_TRIGGER_RECONNECT, null);
        req.setBody("please-trigger".getBytes(StandardCharsets.UTF_8));
        RemotingCommand resp = client.invokeSync(SERVER_ADDR, req, 3000);
        System.out.println("Client received trigger response: "
                + new String(resp.getBody(), StandardCharsets.UTF_8) + "\n");

        // ---------- 4. 等待 server 推送、client 断开重连 ----------
        System.out.println("--- waiting for server push and client reconnect ---");
        Thread.sleep(3000);

        // ---------- 5. 验证重连成功 ----------
        System.out.println("\n--- client sends ping after reconnect ---");
        RemotingCommand pingReq = RemotingCommand.createRequestCommand(CODE_PING, null);
        pingReq.setBody("ping".getBytes(StandardCharsets.UTF_8));
        RemotingCommand pingResp = client.invokeSync(SERVER_ADDR, pingReq, 3000);
        System.out.println("Ping response: "
                + new String(pingResp.getBody(), StandardCharsets.UTF_8));

        // ---------- 6. 清理 ----------
        Thread.sleep(500);
        client.shutdown();
        server.shutdown();
        serverExecutor.shutdown();
        clientExecutor.shutdown();
    }
}

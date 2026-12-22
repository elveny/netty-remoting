# netty-remoting

参考 RocketMQ `remoting` 模块设计的通用 Netty 通信层。

目标：**协议编解码、连接管理、线程调度、流控、心跳、调用模式、双向通信全部收拢到框架内部**，业务方只需要实现 `NettyRequestProcessor` 并注册，不接触 `ChannelHandler`、`ByteBuf`、`EventLoopGroup`。

---

## 特性

- 统一协议对象 `RemotingCommand`（code / opaque / flag / extFields / body）
- 帧格式 `[4B totalLength][4B headerLen][header JSON][body]`，内建 `LengthFieldBasedFrameDecoder` 解决粘包/拆包
- `processorTable: code → (Processor, ExecutorService)`，**业务线程池按业务码隔离**，慢业务不拖快业务
- 三种调用模式：`invokeSync` / `invokeAsync` / `invokeOneway`
- **双向通信**：server 和 client 都能主动向对方发请求；server 通过 `Channel` 发，client 通过 `addr` 发
- 同步调用基于 `responseTable + CountDownLatch`，响应按 `opaque` 精确匹配
- 异步 / 单向调用用 `Semaphore` 限流；信号量生命周期统一收拢在 `invokeAsyncImpl` / `invokeOnewayImpl`
- `ResponseFuture.release()` **幂等**（`AtomicBoolean`），多路径调用不会多还配额
- `responseTable` 定时扫描（**client 和 server 都扫**），超时请求清理 + callback 执行 + 信号量释放
- `IdleStateHandler` 做应用层空闲检测；`ChannelEventListener` 提供连接事件扩展点
- 客户端断线后下次调用自动重连，`channel.closeFuture()` 自动清理失效连接
- `preConnect` / `preConnectAll` 显式预热连接；同一地址并发建连由 `connectingTables` 去重
- `callbackExecutor` 配置化（线程数 + 队列容量），有界队列 + 拒绝时降级同步执行，callback 不丢失、信号量不泄漏
- `maxFrameLength` 可配置（公共配置，server / client 共享）
- 公共配置收拢到 `NettyRemotingConfig` 父类，server / client 差异化字段留在子类
- `SimpleRemotingClient` 门面：单 server 场景构造时绑定默认地址，调用时无需传 `addr`

---

## 项目结构

```
netty-remoting/
├── pom.xml
├── README.md
├── build-zip.sh
└── src/main/java/com/example/remoting/
    ├── common/
    │   ├── RemotingCommand.java
    │   ├── RequestIdGenerator.java
    │   ├── Pair.java
    │   └── ThreadFactoryImpl.java
    ├── protocol/
    │   ├── RemotingSysResponseCode.java
    │   └── RemotingSysRequestCode.java
    ├── exception/
    │   ├── RemotingException.java
    │   ├── RemotingConnectException.java
    │   ├── RemotingTimeoutException.java
    │   └── RemotingTooMuchRequestException.java
    ├── netty/
    │   ├── NettyRequestProcessor.java
    │   ├── InvokeCallback.java
    │   ├── ChannelEventListener.java
    │   ├── ChannelWrapper.java
    │   ├── ResponseFuture.java
    │   ├── NettyRemotingAbstract.java
    │   ├── NettyRemotingConfig.java       ← 公共配置父类
    │   ├── NettyServerConfig.java
    │   ├── NettyClientConfig.java
    │   ├── RemotingServer.java
    │   ├── RemotingClient.java
    │   ├── NettyRemotingServer.java
    │   ├── NettyRemotingClient.java
    │   ├── SimpleRemotingClient.java
    │   ├── codec/
    │   │   ├── RemotingCommandDecoder.java
    │   │   └── RemotingCommandEncoder.java
    │   └── handler/
    │       ├── NettyServerHandler.java
    │       ├── NettyClientHandler.java
    │       └── NettyConnectManageHandler.java
    └── example/
        ├── OrderProcessor.java
        ├── QueryProcessor.java
        ├── PingProcessor.java
        ├── TriggerReconnectProcessor.java
        ├── AsyncPushProcessor.java
        ├── ReconnectRequestProcessor.java
        ├── DefaultDemoMain.java
        ├── SimpleDemoMain.java
        ├── PreConnectDemoMain.java
        └── BidirectionalDemoMain.java
```

---

## 构建

```bash
mvn -q clean package
```

依赖：**Netty 4.2.x**（使用 `MultiThreadIoEventLoopGroup` + `NioIoHandler` 的新 API）、Gson 2.11+、slf4j。

**为什么用 Gson 而不是 fastjson2**：fastjson2 2.0.66 在 JDK 17+ 上会因 `sun.misc.Unsafe::arrayBaseOffset` 调用触发 "terminally deprecated" 警告，且该问题在 fastjson2 上游尚未修复。Gson 无此问题，性能差异在本框架场景（header JSON 几百字节）下可忽略。

---

## 快速开始

### 1. 写业务 Processor

```java
public class OrderProcessor implements NettyRequestProcessor {
    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        String body = new String(request.getBody(), StandardCharsets.UTF_8);
        System.out.println("[OrderProcessor] received: " + body);

        RemotingCommand response = RemotingCommand.createResponseCommand(
            0, null, request.getOpaque());
        response.setBody(("order-ack:" + body).getBytes(StandardCharsets.UTF_8));
        return response;
    }
}
```

业务 Processor 只写业务逻辑，不感知 Netty。

### 2. 启动服务端并注册 Processor

```java
NettyServerConfig serverConfig = new NettyServerConfig();
serverConfig.setListenPort(9876);
// 公共配置从 NettyRemotingConfig 继承，可按需覆盖
serverConfig.setMaxFrameLength(16 * 1024 * 1024);
serverConfig.setCallbackThreads(16);
serverConfig.setCallbackQueueCapacity(1024);

NettyRemotingServer server = new NettyRemotingServer(serverConfig);

ExecutorService orderExecutor = Executors.newFixedThreadPool(8);
ExecutorService queryExecutor = Executors.newFixedThreadPool(4);
server.registerProcessor(1001, new OrderProcessor(), orderExecutor);
server.registerProcessor(1002, new QueryProcessor(), queryExecutor);
server.start();
```

不同业务码可绑定不同线程池，实现业务隔离。

### 3. 客户端调用

三种方式按场景选择，见下文「客户端用法」。

---

## 运行示例

仓库内置四个示例，分别演示不同用法。**同一时间只能运行一个示例**，因为 `DefaultDemoMain`、`SimpleDemoMain`、`BidirectionalDemoMain` 都使用 9876 端口。

### 方式一：通用客户端（多地址场景）

`DefaultDemoMain` 演示 `NettyRemotingClient` 的同步 / 异步 / 单向三种调用，每次调用显式传入目标地址：

```bash
mvn -q exec:java -Dexec.mainClass=com.example.remoting.example.DefaultDemoMain
```

或在 IDE 中直接运行 `DefaultDemoMain`。

预期输出：

```
Server started on port 9876
[OrderProcessor] received: order-123
Sync response: order-ack:order-123
[QueryProcessor] received: query-456
Async response: query-result:query-456
[OrderProcessor] received: oneway-notify
```

### 方式二：单 server 场景（SimpleRemotingClient）

`SimpleDemoMain` 演示面向"客户端只连一个固定服务端"的门面用法：构造时传入默认地址，`start()` 自动预连接，调用时不再传 `addr`。

```bash
mvn -q exec:java -Dexec.mainClass=com.example.remoting.example.SimpleDemoMain
```

或在 IDE 中直接运行 `SimpleDemoMain`。

预期输出：

```
Server started on port 9876
SimpleClient started, defaultAddr=127.0.0.1:9876
[OrderProcessor] received: order-123
Sync response: order-ack:order-123
[QueryProcessor] received: query-456
Async response: query-result:query-456
[OrderProcessor] received: oneway-notify
```

### 方式三：显式预连接（preConnect / preConnectAll）

`PreConnectDemoMain` 演示启动阶段显式预热连接：单个地址 `preConnect`、批量 `preConnectAll`、预连接失败处理、断线后重新预热。该示例同时启动两个服务端（9876 和 9877），并故意传入一个不可达地址演示失败路径。

```bash
mvn -q exec:java -Dexec.mainClass=com.example.remoting.example.PreConnectDemoMain
```

或在 IDE 中直接运行 `PreConnectDemoMain`。

预期输出：

```
Server A(9876) and Server B(9877) started
Server A started on port 9876
Server B started on port 9877
--- preConnect single addr ---
preConnect 127.0.0.1:9876 OK
--- preConnectAll batch ---
preConnect failed: 127.0.0.1:19999 -> RemotingConnectException: connect to <127.0.0.1:19999> failed
--- invoke after preConnect ---
[OrderProcessor] received: ping-A
A response: order-ack:ping-A (cost 3ms)
[QueryProcessor] received: ping-B
B response: query-result:ping-B (cost 2ms)
--- invoke unreachable addr (lazy retry as fallback) ---
invoke unreachable failed as expected: RemotingConnectException
--- simulate reconnect after server restart ---
Server B restarted
re-preConnect B failures: 0
[QueryProcessor] received: ping-B-after-restart
B response after restart: query-result:ping-B-after-restart
```

### 方式四：双向通信（server 主动向 client 发请求）

`BidirectionalDemoMain` 演示 server 主动推送请求：client 发业务请求给 server，server 返回响应后主动向 client 推送 `REQUEST_RECONNECT`，client 响应后关闭 channel 并重连，再发请求验证连接可用。

```bash
mvn -q exec:java -Dexec.mainClass=com.example.remoting.example.BidirectionalDemoMain
```

或在 IDE 中直接运行 `BidirectionalDemoMain`。

预期输出：

```
Server started on port 9876
Client started and preConnect OK

--- client sends trigger-reconnect ---
[Server] received trigger-reconnect request: please-trigger
Client received trigger response: will-trigger-reconnect

--- waiting for server push and client reconnect ---
[Server] client ack: client-will-reconnect
[Client] received REQUEST_RECONNECT: server-asks-reconnect
[Client] closing channel to 127.0.0.1:9876
[Client] channel closed, remoteAddr 127.0.0.1:9876
[Client] reconnected to 127.0.0.1:9876

--- client sends ping after reconnect ---
[Server] PING received
Ping response: pong
```

---

## 客户端用法

### 三种客户端的选型对照

| 场景 | 推荐类 | 调用方式 |
|---|---|---|
| 客户端只连一个固定服务端 | `SimpleRemotingClient` | `client.invokeSync(req, timeout)` |
| 客户端需要连多个服务端（如 RocketMQ 多 Broker） | `NettyRemotingClient` | `client.invokeSync(addr, req, timeout)` |
| 需要显式批量预连接多个地址 | `NettyRemotingClient` | `client.preConnectAll(addrs)` |
| 需要默认地址 + 偶尔调用其他地址 | `SimpleRemotingClient` | 默认用无 `addr` 方法，其他用带 `addr` 重载 |
| server 也需要向 client 推送请求 | 两者都支持 | 见「双向通信」章节 |

### NettyRemotingClient：多地址场景

```java
NettyRemotingClient client = new NettyRemotingClient(new NettyClientConfig());
client.start();

// 同步
RemotingCommand req = RemotingCommand.createRequestCommand(1001, null);
req.setBody("order-123".getBytes(StandardCharsets.UTF_8));
RemotingCommand resp = client.invokeSync("127.0.0.1:9876", req, 3000);

// 异步
client.invokeAsync("127.0.0.1:9876", req, 3000, future -> {
    RemotingCommand r = future.getResponseCommand();
    System.out.println("async: " + new String(r.getBody(), StandardCharsets.UTF_8));
});

// 单向
client.invokeOneway("127.0.0.1:9876", req, 1000);

client.shutdown();
```

### SimpleRemotingClient：单 server 场景

```java
// 1. 创建：默认地址在构造时确定
SimpleRemotingClient client = new SimpleRemotingClient(
    new NettyClientConfig(), "127.0.0.1:9876");

// 2. 启动：内部自动 preConnect(defaultAddr)
//    预连接失败不阻断启动，后续调用会通过懒连接重试建连
client.start();

// 3. 调用：不再传 addr
RemotingCommand req = RemotingCommand.createRequestCommand(1001, null);
req.setBody("order-123".getBytes(StandardCharsets.UTF_8));
RemotingCommand resp = client.invokeSync(req, 3000);

// 4. 断线后需要显式恢复时可调 reconnect()
client.reconnect();

// 5. 需要临时调用其他地址时，仍可用带 addr 的重载
client.invokeSync("127.0.0.1:9877", otherReq, 3000);

// 6. 关闭
client.shutdown();
```

`SimpleRemotingClient` 实现 `RemotingClient` 接口并转发所有带 `addr` 的方法，保留升级空间：业务初期只有单 server，将来需要调用第二节点时无需换类。

### 预连接：preConnect / preConnectAll

| 方法 | 行为 | 失败处理 |
|---|---|---|
| `preConnect(addr)` | 建立并缓存到 `channelTables`，幂等 | 抛 `RemotingConnectException` |
| `preConnectAll(addrs)` | 并行建连，返回失败地址 Map | 不抛异常，失败项进返回值 |

```java
// 1. 预连接单个地址（幂等，重复调用无副作用）
client.preConnect("127.0.0.1:9876");

// 2. 批量预连接，失败项通过返回值获取
Map<String, Throwable> failures = client.preConnectAll(
    Arrays.asList("127.0.0.1:9876", "127.0.0.1:9877", "127.0.0.1:19999"));
failures.forEach((addr, t) ->
    System.out.println("preConnect failed: " + addr + " -> " + t.getMessage()));

// 3. 预连接成功后，invoke 命中已建好的连接，首调无建连延迟
RemotingCommand resp = client.invokeSync("127.0.0.1:9876", req, 3000);
```

#### 预连接失败的处理策略

预连接失败**不影响后续调用**——失败的地址不进 `channelTables`，首次 `invoke` 会走懒连接重新尝试建连。业务可自行选择：

- **快速失败**：`preConnectAll` 返回值非空时直接退出进程
- **降级启动**：记录告警，让业务调用时按需建连
- **周期重试**：起定时任务周期性调用 `preConnectAll`，直至全部成功

#### 断线后的重新预热

服务端重启、网络闪断、空闲超时都会导致 `channelTables` 中的连接失效。`channel.closeFuture()` 监听器会清理失效条目，但存在残留窗口，业务可显式调用 `preConnect` / `preConnectAll` 重建：

```java
// 断线恢复后重新预热
client.preConnectAll(Arrays.asList("127.0.0.1:9877"));

// 或周期性保活
scheduler.scheduleAtFixedRate(
    () -> client.preConnectAll(knownAddrs),
    60, 60, TimeUnit.SECONDS);
```

#### 为什么默认仍是懒连接

`NettyRemotingClient` 是面向"运行时才知道地址"的通用通信层。地址由 `invoke*` 方法的入参传入，客户端构造/`start()` 时不知道要连谁、要连几个。RocketMQ 场景下客户端只配置 NameServer 地址，Broker 地址是运行时从 NameServer 拉路由才拿到的，且随 Broker 上下线动态变化。预连接在这个模型下无处下手，因此默认懒连接：

- 地址在调用时才确定
- 连接集合动态变化（一对多）
- 启动顺序不可控（Client 先于 Server 启动）

预连接作为显式能力补上，解决"首调延迟敏感、地址固定"场景的建连抖动，但不改默认行为。

---

## 双向通信

### 协议不需要改

`RemotingCommand` 已有 `isResponseType()`，`NettyRemotingAbstract.processMessageReceived` 按此分流：

- `isResponseType() == false` → 请求，走 `processorTable` 路由
- `isResponseType() == true` → 响应，走 `responseTable` 匹配

**client 的 `NettyClientHandler` 收到 server 请求时，框架层天然能正确路由**——只要 client 注册了对应 `processor`。server 收到 client 请求同理。这是 RocketMQ 协议设计的优势：对称协议，双向通信零成本。

### 两边 API 对照

| 能力 | client（`NettyRemotingClient`） | server（`NettyRemotingServer`） |
|---|---|---|
| 注册业务处理器 | `registerProcessor(code, processor, executor)` | `registerProcessor(code, processor, executor)` |
| 注册默认处理器 | `registerDefaultProcessor(processor, executor)` | `registerDefaultProcessor(processor, executor)` |
| 同步发送 | `invokeSync(addr, req, timeout)` | `invokeSync(Channel, req, timeout)` |
| 异步发送 | `invokeAsync(addr, req, timeout, callback)` | `invokeAsync(Channel, req, timeout, callback)` |
| 单向发送 | `invokeOneway(addr, req, timeout)` | `invokeOneway(Channel, req, timeout)` |
| 连接预热 | `preConnect(addr)` / `preConnectAll(addrs)` | 不需要（server 被动接收） |
| 连接枚举 | — | `getChannels()` / `forEachChannel(action)` |

server 端的发送目标是 `Channel`——从 `ctx.channel()`（处理请求时拿到）或从 `channels` 表（通过 `forEachChannel` 遍历）获取。client 端的发送目标是 `addr`——连接由 `channelTables` 管理。

### 使用示例：server 推请求，client 处理

**① client 注册处理 server 请求的 processor**

```java
NettyRemotingClient client = new NettyRemotingClient(new NettyClientConfig());
ExecutorService clientExecutor = Executors.newFixedThreadPool(4);
client.registerProcessor(RemotingSysRequestCode.REQUEST_RECONNECT,
    new ReconnectRequestProcessor(client), clientExecutor);
client.start();
client.preConnect("127.0.0.1:9876");
```

**② server 在处理业务请求时，通过 `ctx.channel()` 主动向 client 推请求**

```java
public class AsyncPushProcessor implements NettyRequestProcessor {
    private final NettyRemotingServer server;

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody("will-trigger-reconnect".getBytes(StandardCharsets.UTF_8));

        // 延迟推送，等当前响应写完
        ctx.channel().eventLoop().schedule(() -> {
            RemotingCommand reconnectReq = RemotingCommand.createRequestCommand(
                RemotingSysRequestCode.REQUEST_RECONNECT, null);
            // 用 invokeAsync，不在 EventLoop 线程阻塞
            server.invokeAsync(ctx.channel(), reconnectReq, 3000, future -> {
                RemotingCommand resp = future.getResponseCommand();
                if (resp == null) {
                    System.err.println("[Server] async push failed, cause=" + future.getCause());
                } else {
                    System.out.println("[Server] async push ack: "
                        + new String(resp.getBody(), StandardCharsets.UTF_8));
                }
            });
        }, 500, TimeUnit.MILLISECONDS);

        return response;
    }
}
```

**③ 或遍历所有已连接 client 批量推送**

```java
server.forEachChannel(ch -> {
    try {
        server.invokeOneway(ch, someCmd, 1000);   // timeout 用于信号量等待
    } catch (Exception e) { /* log */ }
});
```

**④ client 处理 server 推送的请求**

```java
public class ReconnectRequestProcessor implements NettyRequestProcessor {
    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(0, null, request.getOpaque());
        response.setBody("client-will-reconnect".getBytes(StandardCharsets.UTF_8));

        // 延迟关闭：确保 response 已写回，再关闭 channel 并重连
        ctx.channel().eventLoop().schedule(() -> {
            String addr = ctx.channel().remoteAddress().toString().replaceFirst("^/", "");
            ctx.channel().close();
            ctx.channel().eventLoop().schedule(() -> {
                try {
                    client.preConnect(addr);   // 主动重连
                } catch (Exception e) { /* log */ }
            }, 500, TimeUnit.MILLISECONDS);
        }, 300, TimeUnit.MILLISECONDS);

        return response;
    }
}
```

### 系统级请求码

`RemotingSysRequestCode` 预定义了几个系统级 code，业务自定义 code 不应与之冲突：

| 常量 | 值 | 用途 |
|---|---|---|
| `REQUEST_RECONNECT` | 2001 | 服务端要求客户端断开并重连 |
| `HEARTBEAT` | 2002 | 心跳 |

### 注意

- **同一进程内 client 和 server 双向通信时，各自有独立的 `responseTable` 和 `processorTable`**，`opaque` 空间由静态 `RequestIdGenerator` 全局递增，不会冲突。
- **server 推送后需要确保响应写完再关闭/复用 channel**：示例中用 `eventLoop().schedule()` 延迟 300-500ms，业务侧可根据 channel 负载调整。
- **不要在 EventLoop 线程里调 `invokeSync`**：`waitResponse` 是 `CountDownLatch.await(timeoutMillis)`，会阻塞 EventLoop 整整 `timeoutMillis`。框架在 `invokeSync` 入口做了 `channel.eventLoop().inEventLoop()` 检查，误用会立刻抛 `IllegalStateException`。**用 `invokeAsync` 替代**。
- **server 推送请求也会占用 server 自己的 `semaphoreAsync`**：与 client 的 `semaphoreAsync` 是不同实例，互不影响。server 侧也有 `scanResponseTable` 定时扫描，超时请求会被清理并释放配额。

---

## 协议

### 帧格式

```
+----------------+----------------+----------------+----------------+
| 4B totalLength | 4B headerLen   | header (JSON)  | body (bytes)   |
+----------------+----------------+----------------+----------------+
```

- `totalLength` 由 `LengthFieldBasedFrameDecoder` 处理，解决 TCP 粘包/拆包
- `headerLen` 让解码器先读 JSON 头，剩余字节作为 `body` 原样交给业务
- `header JSON` 用 Gson 序列化整个 `RemotingCommand`（除 body 外），`disableHtmlEscaping()` 避免 `< > &` 被转义
- 帧最大长度由 `NettyRemotingConfig.maxFrameLength` 决定（默认 8MB），超过会被 `LengthFieldBasedFrameDecoder` 拒绝

### RemotingCommand 字段

| 字段 | 类型 | 含义 |
|---|---|---|
| `code` | int | 业务码，用于路由到 Processor |
| `opaque` | int | 请求 ID，异步响应匹配键；进程内唯一，不需要跨机器唯一 |
| `flag` | int | bit0: 0=request / 1=response；bit1: 0=非单向 / 1=单向 |
| `extFields` | Map | 可扩展头，如 `remark` |
| `body` | byte[] | 业务载荷，框架不解析；`transient` 字段，Gson 默认不序列化到 header JSON |

### 为什么用 Gson 而不是 fastjson2

fastjson2 2.0.66 在 JDK 17+ 上调用 `sun.misc.Unsafe::arrayBaseOffset`（内部用于加速 `BigInteger` 等类型的反射访问），触发 JDK 的 "terminally deprecated" 警告。该问题在 fastjson2 上游尚未修复（GitHub issue #3996 / #3558 仍开放）。Gson 无此问题，且本框架每个 RPC 只有几百字节的 header JSON 走序列化，性能差异可忽略。

### 为什么 opaque 用 AtomicInteger 而不是雪花算法

`opaque` 的作用域是"客户端进程 + 请求在途窗口"，`responseTable` 是客户端本地的 `ConcurrentHashMap`，两台客户端各自维护各自的表，`opaque` 重复互不影响。雪花算法解决的是跨节点全局唯一问题，两者解决的不是同一个问题。

`int` 回绕到 0 后碰撞的条件是"旧请求仍在 `responseTable` 中未超时"。按每秒 10 万请求、超时 3 秒算，需要约 11.9 小时才回绕一次，而碰撞窗口只有 3 秒内的在途请求。RocketMQ 本身也用 `AtomicInteger`。

雪花算法还有真实的运维成本：需要分配并持久化 `workerId` / `datacenterId`，需要处理时钟回拨（NTP 校时、虚拟机迁移会触发），需要监控时钟健康。这些代价是为了"全局唯一"，而 `opaque` 不需要全局唯一。另外 `opaque` 是 `int`，改成 `long` 后 JSON 序列化对老客户端/老服务端不兼容，必须双端同步升级。

如果业务需要链路追踪 ID，正确做法是新增一个 `traceId` 字段而不是替换 `opaque`，两者职责分离。

---

## 关键设计

### 1. 业务线程池按 code 隔离

`processorTable` 的 value 是 `Pair<NettyRequestProcessor, ExecutorService>`。框架收到请求后：

1. 按 `cmd.getCode()` 查 `processorTable`
2. 把 `processRequest` 封装成 `Runnable`，提交到对应的业务线程池
3. 业务线程池中的 Processor 返回 `RemotingCommand` 作为响应，框架写回 Channel

这样慢业务不会占用 Netty IO 线程，也不会拖垮快业务。

### 2. 同步调用：responseTable + CountDownLatch

发送前把 `ResponseFuture` 按 `opaque` 放入 `ConcurrentHashMap`，响应到达时取出并 `countDown`，发送线程被唤醒。`invokeSync` 的 `timeoutMillis` 必须**覆盖建连时间**，否则会出现"业务超时了但连接其实还在建"。

### 3. 信号量生命周期：绑定到 ResponseFuture，不绑定到方法

`invokeAsyncImpl` 是异步发起，**方法退出 ≠ 操作完成**。信号量的语义是"限制未完成请求数"，必须绑定到 `ResponseFuture` 的终止事件上，而不是方法返回时。

三条 release 路径 + 一条兜底：

| 路径 | release 位置 |
|---|---|
| 响应到达（`processResponseCommand`） | `finally responseFuture.release()` |
| `writeAndFlush` 异步失败（listener 触发） | listener 内 `finally responseFuture.release()` |
| `writeAndFlush` 同步抛异常 | `invokeAsyncImpl` 的 catch 内 `responseFuture.release()` |
| 响应永远不来（超时） | `scanResponseTable` 超时后 `responseFuture.release()` |

`invokeOnewayImpl` 不需要等响应，方法返回即"完成"，因此信号量获取和释放都在方法内部用 `try-finally` 管理。

### 4. ResponseFuture.release() 幂等

`ResponseFuture` 有 `AtomicBoolean released`：

```java
public void release() {
    if (releaseSemaphore != null && released.compareAndSet(false, true)) {
        releaseSemaphore.release();
    }
}
```

无论 `processResponseCommand`、listener、`scanResponseTable` 谁先调、调几次，`semaphoreAsync.release()` 只执行一次。这修复了并发窗口下"多还配额"的问题（响应到达 + 扫描超时同时命中同一 `ResponseFuture`）。

### 5. processResponseCommand 加 try-finally 兜底

`responseTable.remove(opaque)` 在 if 块的第一步——从这之后任何异常，`scanResponseTable` 都找不到这个条目，无法兜底。因此 `processResponseCommand` 用 try-finally：

```java
if (responseFuture != null) {
    responseTable.remove(opaque);
    try {
        responseFuture.setResponseCommand(cmd);
        if (responseFuture.getInvokeCallback() != null) {
            executeInvokeCallback(responseFuture);
        } else {
            responseFuture.putResponse(cmd);
        }
    } finally {
        responseFuture.release();
    }
}
```

真正的风险点是 `callbackExecutor.submit()` 抛 `RejectedExecutionException`（队列满 / 已 shutdown）——之前会导致 release 跳过、信号量泄漏、callback 丢失。现在 `executeInvokeCallback` 内部 catch 这个异常并降级同步执行，外层 `finally` 再兜一次。

### 6. callbackExecutor 配置化 + 拒绝降级

`NettyRemotingConfig` 提供 `callbackThreads` / `callbackQueueCapacity`（公共配置，两端继承）。有界队列 + 默认 `AbortPolicy`（队列满时抛 `RejectedExecutionException`）。

`executeInvokeCallback` 捕获拒绝异常降级为**同步执行 callback**：

```java
try {
    callbackExecutor.submit(() -> {
        try {
            responseFuture.executeInvokeCallback();
        } finally {
            responseFuture.release();
        }
    });
} catch (RejectedExecutionException e) {
    log.warn("callbackExecutor rejected, fallback to sync execution", e);
    try {
        responseFuture.executeInvokeCallback();
    } catch (Throwable t) {
        log.warn("sync callback failed", t);
    } finally {
        responseFuture.release();
    }
}
```

代价是降级时 callback 在 Netty IO 线程执行，会阻塞 EventLoop——所以 `callbackThreads` / `callbackQueueCapacity` 要按压测调大，避免频繁触发降级。观察到降级告警说明线程池容量不足，应该扩线程而不是改无界队列。

### 7. 并发建连去重

`NettyRemotingClient.createChannel` 用 `connectingTables: Map<addr, CompletableFuture<Channel>>` 去重。同一地址的并发建连只会发生一次，其余线程等 `CompletableFuture.get()`，不浪费 fd。

替换失效条目用 CAS 循环而不是单次 `putIfAbsent`——避免"旧条目还在、新条目入不了表"的静默失败。

### 8. 断线自动清表

```java
channel.closeFuture().addListener(f -> channelTables.remove(addr, wrapper));
```

两参数 `remove(addr, wrapper)` 确保不会误删后来新建的同地址连接。`invoke*` 里 `channelTables.remove(addr)` 也已经统一改为 `closeChannel(addr, channel)`（内部用两参数 remove）。

### 9. 应用层空闲检测

禁用 TCP keepalive（操作系统级探测间隔过长且无法判断应用存活），用 `IdleStateHandler` 做应用层空闲检测。`NettyConnectManageHandler` 在 `ALL_IDLE` 事件触发时主动关闭连接。

### 10. 连接事件扩展点

`ChannelEventListener` 可选传入，框架在 `NettyConnectManageHandler` 中回调：

```java
public interface ChannelEventListener {
    void onChannelConnect(String remoteAddr, Channel channel);
    void onChannelClose(String remoteAddr, Channel channel);
    void onChannelException(String remoteAddr, Channel channel, Throwable cause);
    void onChannelIdle(String remoteAddr, Channel channel);
}
```

不传也能正常运行。

### 11. responseTable 定时扫描（双向通信必需）

server 和 client 都可能主动向对端发请求，`responseTable` 里的 `ResponseFuture` 如果响应永远不来（对端卡死、网络丢失），会永久占用信号量配额、业务 callback 永远不执行。

`startResponseTableScanner()` 在 `NettyRemotingAbstract` 里启动每秒一次的扫描任务（`timer` 也上移到父类），对超时的 `ResponseFuture`：

1. 用两参数 `responseTable.remove(key, future)` 移除，避免和 `processResponseCommand` 并发冲突
2. 设置超时 cause（`RemotingTimeoutException`）
3. 执行 callback（业务能收到超时通知）
4. 释放信号量

**client 和 server 的 `start()` 里都要调用 `startResponseTableScanner()`**——这是双向通信后 server 侧的新增需求。早期只有 client 扫，server 侧 `responseTable` 里的超时项会永久泄漏。

shutdown 时 `clearResponseTable()` 会清理剩余的在途请求，给 callback 最后一次执行机会。如果 shutdown 时有在途请求，会打 warn 日志提示"优雅停机流程缺了等待在途请求完成这一步"。

### 12. 公共配置父类：NettyRemotingConfig

server 和 client 共用的框架层配置收拢到 `NettyRemotingConfig`：

- `maxFrameLength`（帧最大长度）
- `callbackThreads` / `callbackQueueCapacity`（callbackExecutor 配置）

`NettyRemotingAbstract` 构造改为接收 `NettyRemotingConfig`——未来新增框架层通用配置只改一处，不需要同步修改 server/client 两套构造。server/client 差异化的字段（端口、worker 线程数、连接超时等）留在各自的子类。

---

## 配置项

### 公共配置（`NettyRemotingConfig`，server / client 共用）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `maxFrameLength` | 8MB | 帧解码器允许的最大帧长度，**建议两端设相同值**；必须 `> 8` |
| `callbackThreads` | 16 | callbackExecutor 线程数；必须 `> 0` |
| `callbackQueueCapacity` | 1024 | callbackExecutor 队列容量；`<=0` 表示无界 |

### Server 专属（`NettyServerConfig extends NettyRemotingConfig`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `listenPort` | 8888 | 监听端口 |
| `serverWorkerThreads` | `max(4, CPU*2)` | Worker 线程数 |
| `serverChannelMaxIdleTimeSeconds` | 120 | 服务端读空闲超时 |
| `sendBufferSize` | 65535 | SO_SNDBUF |
| `receiveBufferSize` | 65535 | SO_RCVBUF |

### Client 专属（`NettyClientConfig extends NettyRemotingConfig`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `clientWorkerThreads` | 4 | Worker 线程数 |
| `clientChannelMaxIdleTimeSeconds` | 120 | 客户端空闲超时 |
| `clientSocketSndBufSize` | 65535 | SO_SNDBUF |
| `clientSocketRcvBufSize` | 65535 | SO_RCVBUF |
| `connectTimeoutMillis` | 3000 | 建连超时 |
| `preConnectParallelism` | 8 | `preConnectAll` 并行度 |

**注意**：公共配置（`maxFrameLength` / `callbackThreads` / `callbackQueueCapacity`）**只在构造时生效**——它们是 `ExecutorService`、`LengthFieldBasedFrameDecoder` 的初始化参数，无法在 `start()` 后动态调整，必须在 `new NettyRemotingServer(config)` / `new NettyRemotingClient(config)` 之前 `set` 好。

---

## 错误处理

### 异常

| 异常 | 触发场景 |
|---|---|
| `RemotingConnectException` | 建连失败 / 地址不可达 / 建连超时 |
| `RemotingTimeoutException` | 同步调用超时（`timeoutMillis` 内无响应） |
| `RemotingTooMuchRequestException` | 异步 / 单向调用信号量获取超时 |
| `RemotingException` | 发送请求失败（channel 已关闭等） |
| `IllegalStateException` | 在 EventLoop 线程里调用 `invokeSync`（防误用） |
| `IllegalArgumentException` | `timeoutMillis <= 0` / `maxFrameLength <= 8` / `callbackThreads <= 0` |

### 系统响应码

见 `RemotingSysResponseCode`：

| 响应码 | 含义 |
|---|---|
| `0` (SUCCESS) | 成功 |
| `1` (SYSTEM_ERROR) | 业务 Processor 抛异常 |
| `2` (SYSTEM_BUSY) | 业务线程池拒绝（`RejectedExecutionException`） |
| `3` (REQUEST_CODE_NOT_SUPPORTED) | 未注册的 code |

### 建议监控的指标

| 指标 | 含义 | 建议告警阈值 |
|---|---|---|
| `callback_fallback_sync_count` | `executeInvokeCallback` 降级次数 | > 0 即告警 |
| `response_timeout_release_count` | `scanResponseTable` 超时释放次数 | 持续 > 0 告警 |
| `semaphore_async_in_use` | `semaphoreAsync` 当前占用数 | > 80% 初始值持续 30s 告警 |
| `callbackExecutor_queue_depth` | callbackExecutor 队列深度 | > 50% 容量告警 |
| `clear_response_table_count` | shutdown 时清理的在途请求数 | > 0 时排查优雅停机流程 |

---

## 注意事项

- **`DefaultDemoMain`、`SimpleDemoMain`、`BidirectionalDemoMain` 都使用 9876 端口**，不要同时运行。需要并行验证时改其中一个的 `listenPort` 和客户端地址。
- **`PreConnectDemoMain` 里的 `UNREACHABLE = "127.0.0.1:19999"`** 是刻意造的不可达地址。如果你的环境该端口恰好有服务监听，换成其他大概率空闲的端口。
- **预连接成功不等于连接可持续**。`IdleStateHandler` 空闲超时关闭连接后，下次调用会走懒连接重建；如需保活，业务起定时任务周期性调 `preConnectAll`。
- **`preConnectAll` 不设整体超时**。遍历所有 future 调 `get()`，会被最慢的地址卡住。业务如需控制总耗时，自行用 `Future` 或改方法签名加 `totalTimeoutMillis`。
- **`opaque` 是 `int`，进程内唯一即可**。不要改成 `long` 或雪花 ID，协议不兼容且无实际收益。
- **`maxFrameLength` 建议两端设相同值**（或 client ≤ server）。不一致时，对端发出的超限帧会被 `LengthFieldBasedFrameDecoder` 拒绝并关闭连接，**发送方无法从断连中直接得知是帧长度超限**——排查时容易走弯路。
- **注册给 `registerProcessor` 的 `ExecutorService` 由业务方自行管理生命周期**，框架不会在 `shutdown()` 时关闭它们。业务应用的关闭流程里应当按「先 `server.shutdown()` / `client.shutdown()`，再 `executor.shutdown()`」的顺序关闭，避免框架还在提交任务时线程池已拒绝执行。
- **`callbackThreads` / `callbackQueueCapacity` / `maxFrameLength` 只在构造时生效**，必须 `new` 之前 `set` 好。
- **`callbackExecutor` 拒绝时回调会降级到 Netty IO 线程同步执行**，会阻塞 EventLoop。频繁触发说明容量不足，扩线程而不是改无界队列。
- **`invokeSync` 不能在 EventLoop 线程里调用**。`waitResponse` 用的是 `CountDownLatch`，不会触发 Netty 的 `BlockingOperationException` 保护。框架在 `invokeSync` 入口做了 `channel.eventLoop().inEventLoop()` 检查，误用会立刻抛 `IllegalStateException`。
- **业务 Processor 返回 `null` response 时，server 会打 warn 日志**（`processor X returned null response for code=Y, opaque=Z, client will timeout`）。看到这条日志立刻查对应 Processor 是否有分支遗漏或异常被吞。注意 oneway 调用返回 null 是合法的，不会告警。
- **`executeInvokeCallback` 内部的 `finally responseFuture.release()` 不要删**——它承担 `invokeAsyncImpl` 的 `writeAndFlush` 失败 listener 路径的 release 职责，`processResponseCommand` 的 `finally` 只是多加一层保险。
- **`invokeAsyncImpl` 不能改成 `finally` 释放信号量**——异步调用方法退出时请求还在路上，`finally` 释放会让限流失效。信号量必须绑定到 `ResponseFuture` 的终止事件。
- **`startResponseTableScanner()` 在 server 和 client 的 `start()` 里都要调用**。如果业务自行扩展了新的 `RemotingServer` / `RemotingClient` 子类，别忘了在 `start()` 里调用它，否则 `responseTable` 里的超时项永远不会被清理。
- **Netty 版本要求 4.2.x**。实现使用 `MultiThreadIoEventLoopGroup` + `NioIoHandler.newFactory()` 替换了 4.1 的 `NioEventLoopGroup`；`SO_KEEPALIVE` 等连接级选项放在 `childOption()` 里而不是 `option()` 里。
- **Gson 序列化必须配 `disableHtmlEscaping()`**。否则 `extFields` 里包含 `<`、`>`、`&` 时会被转义成 `\u003c` 等，header JSON 体积膨胀且与原值不匹配。
- **`body` 字段的 `transient` 关键字不要删**。Gson 靠这个关键字判断是否跳过序列化——删了之后 `body` 会同时出现在 header JSON 和帧尾，传输量翻倍且二进制内容会以 UTF-8 编码损坏。
- **Gson 反序列化按字段名匹配**。如果将来改字段名，需要加 `@SerializedName("oldName")` 保持协议兼容。这与 fastjson2 的 `@JSONField(name=...)` 语义等价。
增加心跳处理示例
1. 创建一个心跳处理类，实现ChannelInboundHandlerAdapter类，并重写userEventTriggered方法。
2. 在userEventTriggered方法中，判断事件是否为IdleStateEvent类型，如果是，则根据IdleStateEvent的state属性，判断是读空闲、写空闲还是读写空闲，并进行相应的处理。
3. 在Netty客户端或服务端的ChannelInitializer中，添加心跳处理类。
4. 配置心跳检测参数，包括读空闲时间、写空闲时间、读写空闲时间、心跳检测时间间隔等。
5. 启动Netty客户端或服务端，开始进行心跳检测。
6. 如果检测到空闲时间过长，可以进行以下处理：
1. 关闭连接，释放资源。
2. 记录日志，进行异常处理。
3. 通知上层应用，进行相应的处理。
4. 如果检测到异常，可以进行以下处理：
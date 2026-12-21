package site.elven.remoting.netty;

/**
 * Remoting 层通用配置：只放框架层字段（callbackExecutor 配置等），
 * 与 server/client 的业务语义无关。
 * 差异化的字段（端口、worker 线程数、连接超时等）留在子类。
 */
public abstract class NettyRemotingConfig {
    /** 帧解码器允许的最大帧长度，server/client 建议一致 */
    private int maxFrameLength = 1024 * 1024 * 8; // 8M
    /** callbackExecutor 线程数 */
    private int callbackThreads = 16;
    /** callbackExecutor 队列容量，<=0 表示无界（生产不建议） */
    private int callbackQueueCapacity = 1024;

    public int getMaxFrameLength() { return maxFrameLength; }
    public void setMaxFrameLength(int maxFrameLength) {
        if (maxFrameLength <= 8) {
            // 帧头至少 8 字节：totalLength(4B) + headerLen(4B)，小于这个值任何帧都会解码失败
            throw new IllegalArgumentException(
                    "maxFrameLength must be > 8, got " + maxFrameLength);
        }
        this.maxFrameLength = maxFrameLength;
    }
    public int getCallbackThreads() { return callbackThreads; }
    public void setCallbackThreads(int callbackThreads) { this.callbackThreads = callbackThreads; }
    public int getCallbackQueueCapacity() { return callbackQueueCapacity; }
    public void setCallbackQueueCapacity(int callbackQueueCapacity) { this.callbackQueueCapacity = callbackQueueCapacity; }

}

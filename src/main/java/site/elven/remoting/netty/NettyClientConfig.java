package site.elven.remoting.netty;

public class NettyClientConfig extends NettyRemotingConfig {
    private int clientWorkerThreads = 4;
    private int clientChannelMaxIdleTimeSeconds = 120;
    private int clientSocketSndBufSize = 65535;
    private int clientSocketRcvBufSize = 65535;
    private int connectTimeoutMillis = 3000;
    /** 预连接并行度，默认 8 */
    private int preConnectParallelism = 8;

    public int getClientWorkerThreads() { return clientWorkerThreads; }
    public void setClientWorkerThreads(int clientWorkerThreads) { this.clientWorkerThreads = clientWorkerThreads; }
    public int getClientChannelMaxIdleTimeSeconds() { return clientChannelMaxIdleTimeSeconds; }
    public void setClientChannelMaxIdleTimeSeconds(int v) { this.clientChannelMaxIdleTimeSeconds = v; }
    public int getClientSocketSndBufSize() { return clientSocketSndBufSize; }
    public void setClientSocketSndBufSize(int v) { this.clientSocketSndBufSize = v; }
    public int getClientSocketRcvBufSize() { return clientSocketRcvBufSize; }
    public void setClientSocketRcvBufSize(int v) { this.clientSocketRcvBufSize = v; }
    public int getConnectTimeoutMillis() { return connectTimeoutMillis; }
    public void setConnectTimeoutMillis(int v) { this.connectTimeoutMillis = v; }
    public int getPreConnectParallelism() { return preConnectParallelism; }
    public void setPreConnectParallelism(int v) { this.preConnectParallelism = v; }
}

package site.elven.remoting.netty;

public class NettyServerConfig extends NettyRemotingConfig {
    private int listenPort = 8888;
    private int serverWorkerThreads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
    private int serverChannelMaxIdleTimeSeconds = 120;
    private int sendBufferSize = 65535;
    private int receiveBufferSize = 65535;

    public int getListenPort() { return listenPort; }
    public void setListenPort(int listenPort) { this.listenPort = listenPort; }
    public int getServerWorkerThreads() { return serverWorkerThreads; }
    public void setServerWorkerThreads(int serverWorkerThreads) { this.serverWorkerThreads = serverWorkerThreads; }
    public int getServerChannelMaxIdleTimeSeconds() { return serverChannelMaxIdleTimeSeconds; }
    public void setServerChannelMaxIdleTimeSeconds(int serverChannelMaxIdleTimeSeconds) { this.serverChannelMaxIdleTimeSeconds = serverChannelMaxIdleTimeSeconds; }
    public int getSendBufferSize() { return sendBufferSize; }
    public void setSendBufferSize(int sendBufferSize) { this.sendBufferSize = sendBufferSize; }
    public int getReceiveBufferSize() { return receiveBufferSize; }
    public void setReceiveBufferSize(int receiveBufferSize) { this.receiveBufferSize = receiveBufferSize; }
}

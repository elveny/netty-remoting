package site.elven.remoting.netty;

import io.netty.channel.Channel;

public class ChannelWrapper {
    private final Channel channel;
    private volatile boolean closed;

    public ChannelWrapper(Channel channel) { this.channel = channel; }

    public boolean isOK() {
        return channel != null && channel.isActive() && !closed;
    }

    public void close() {
        this.closed = true;
        if (channel != null) {
            channel.close();
        }
    }

    public Channel getChannel() { return channel; }
}
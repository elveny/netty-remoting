package site.elven.remoting.netty;

import site.elven.remoting.common.RemotingCommand;
import io.netty.channel.Channel;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ResponseFuture {
    private final int opaque;
    private final Channel processChannel;
    private final long timeoutMillis;
    private final InvokeCallback invokeCallback;
    private final long beginTimestamp = System.currentTimeMillis();
    private final CountDownLatch countDownLatch = new CountDownLatch(1);
    private final Semaphore releaseSemaphore;
    private final AtomicBoolean semaphoreReleased = new AtomicBoolean(false);


    private volatile RemotingCommand responseCommand;
    private volatile boolean sendRequestOK = true;
    private volatile Throwable cause;

    public ResponseFuture(Channel channel, int opaque, long timeoutMillis,
                          InvokeCallback invokeCallback, Semaphore releaseSemaphore) {
        this.opaque = opaque;
        this.processChannel = channel;
        this.timeoutMillis = timeoutMillis;
        this.invokeCallback = invokeCallback;
        this.releaseSemaphore = releaseSemaphore;
    }

    public void putResponse(final RemotingCommand responseCommand) {
        this.responseCommand = responseCommand;
        this.countDownLatch.countDown();
    }

    public RemotingCommand waitResponse(final long timeoutMillis) throws InterruptedException {
        this.countDownLatch.await(timeoutMillis, TimeUnit.MILLISECONDS);
        return this.responseCommand;
    }

    public void release() {
        if (releaseSemaphore != null && semaphoreReleased.compareAndSet(false, true)) {
            releaseSemaphore.release();
        }
    }

    public void executeInvokeCallback() {
        if (invokeCallback != null) {
            invokeCallback.operationComplete(this);
        }
    }

    public int getOpaque() { return opaque; }
    public Channel getProcessChannel() { return processChannel; }
    public long getTimeoutMillis() { return timeoutMillis; }
    public long getBeginTimestamp() { return beginTimestamp; }
    public InvokeCallback getInvokeCallback() { return invokeCallback; }
    public RemotingCommand getResponseCommand() { return responseCommand; }
    public void setResponseCommand(RemotingCommand responseCommand) { this.responseCommand = responseCommand; }
    public boolean isSendRequestOK() { return sendRequestOK; }
    public void setSendRequestOK(boolean sendRequestOK) { this.sendRequestOK = sendRequestOK; }
    public Throwable getCause() { return cause; }
    public void setCause(Throwable cause) { this.cause = cause; }
}

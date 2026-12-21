package site.elven.remoting.netty;

public interface InvokeCallback {
    void operationComplete(ResponseFuture responseFuture);
}

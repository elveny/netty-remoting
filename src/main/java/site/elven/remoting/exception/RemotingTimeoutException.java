package site.elven.remoting.exception;

public class RemotingTimeoutException extends RemotingException {
    public RemotingTimeoutException(long timeoutMillis) {
        super("wait response on the channel <" + timeoutMillis + "ms> timeout");
    }
}

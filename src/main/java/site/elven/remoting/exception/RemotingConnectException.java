package site.elven.remoting.exception;

public class RemotingConnectException extends RemotingException {
    public RemotingConnectException(String addr) {
        super("connect to <" + addr + "> failed");
    }
}
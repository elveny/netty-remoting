package site.elven.remoting.protocol;

/**
 * 系统级请求码，业务方自定义的 code 不应与这些冲突。
 */
public class RemotingSysRequestCode {
    /** 服务端要求客户端断开并重连 */
    public static final int REQUEST_RECONNECT = 2001;
    /** 心跳（预留） */
    public static final int HEARTBEAT = 2002;
}

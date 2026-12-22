package site.elven.remoting.common;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import io.netty.buffer.ByteBuf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

public class RemotingCommand {
    public static final int RPC_TYPE = 0;   // 0: request, 1: response
    public static final int RPC_ONEWAY = 1; // 0: not oneway, 1: oneway

    /**
     * Gson 实例，线程安全，全局共享。
     * disableHtmlEscaping：避免 < > & 等被转义成 \u003c 等，协议里 remark 可能包含这些字符。
     * Gson 默认忽略 transient 字段，所以 body 不会被序列化到 header JSON。
     */
    private static final Gson GSON = new GsonBuilder()
            .disableHtmlEscaping()
            .create();

    private int code;
    private int opaque;
    private int flag;
    private Map<String, String> extFields;
    /** 二进制载荷，transient 确保 GSON 不把它放进 header JSON，单独走帧尾 */
    private transient byte[] body;

    public static RemotingCommand createRequestCommand(int code, Map<String, String> extFields) {
        RemotingCommand cmd = new RemotingCommand();
        cmd.setCode(code);
        cmd.setExtFields(extFields);
        cmd.setOpaque(RequestIdGenerator.getAndIncrement());
        return cmd;
    }

    public static RemotingCommand createResponseCommand(int code, String remark, int opaque) {
        RemotingCommand cmd = new RemotingCommand();
        cmd.setCode(code);
        cmd.setOpaque(opaque);
        cmd.markResponseType();
        if (remark != null) {
            cmd.addExtField("remark", remark);
        }
        return cmd;
    }

    public void addExtField(String key, String value) {
        if (extFields == null) {
            extFields = new HashMap<>();
        }
        extFields.put(key, value);
    }

    public void markResponseType() { flag |= 1 << RPC_TYPE; }
    public boolean isResponseType() { return (flag & (1 << RPC_TYPE)) != 0; }
    public void markOnewayRPC() { flag |= 1 << RPC_ONEWAY; }
    public boolean isOnewayRPC() { return (flag & (1 << RPC_ONEWAY)) != 0; }

    /** 帧格式: [4B totalLength][4B headerLen][header JSON][body] */
    public ByteBuffer encode() {
        byte[] headerData = GSON.toJson(this).getBytes(StandardCharsets.UTF_8);
        int bodyLen = body == null ? 0 : body.length;
        int totalLength = 4 + headerData.length + bodyLen;
        ByteBuffer buf = ByteBuffer.allocate(4 + totalLength);
        buf.putInt(totalLength);
        buf.putInt(headerData.length);
        buf.put(headerData);
        if (body != null) {
            buf.put(body);
        }
        buf.flip();
        return buf;
    }

    public static RemotingCommand decode(ByteBuf frame) {
        int headerLength = frame.readInt();
        if (headerLength < 0 || headerLength > frame.readableBytes()) {
            throw new IllegalStateException(
                    "invalid headerLength " + headerLength
                            + ", readable " + frame.readableBytes());
        }
        byte[] headerData = new byte[headerLength];
        frame.readBytes(headerData);
        RemotingCommand cmd = GSON.fromJson(
                new String(headerData, StandardCharsets.UTF_8), RemotingCommand.class);
        int bodyLength = frame.readableBytes();
        if (bodyLength > 0) {
            byte[] body = new byte[bodyLength];
            frame.readBytes(body);
            cmd.body = body;
        }
        return cmd;
    }

    public int getCode() { return code; }
    public void setCode(int code) { this.code = code; }
    public int getOpaque() { return opaque; }
    public void setOpaque(int opaque) { this.opaque = opaque; }
    public int getFlag() { return flag; }
    public void setFlag(int flag) { this.flag = flag; }
    public Map<String, String> getExtFields() { return extFields; }
    public void setExtFields(Map<String, String> extFields) { this.extFields = extFields; }
    public byte[] getBody() { return body; }
    public void setBody(byte[] body) { this.body = body; }
}
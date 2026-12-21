package site.elven.remoting.netty.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;
import site.elven.remoting.common.RemotingCommand;

import java.nio.ByteBuffer;

public class RemotingCommandEncoder extends MessageToByteEncoder<RemotingCommand> {
    @Override
    protected void encode(ChannelHandlerContext ctx, RemotingCommand msg, ByteBuf out) {
        ByteBuffer bb = msg.encode();
        out.writeBytes(bb);
    }
}

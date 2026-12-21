package site.elven.remoting.netty.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import site.elven.remoting.common.RemotingCommand;

public class RemotingCommandDecoder extends LengthFieldBasedFrameDecoder {
    public static final int DEFAULT_MAX_FRAME_LENGTH = 8 * 1024 * 1024;

    public RemotingCommandDecoder() { this(DEFAULT_MAX_FRAME_LENGTH); }
    public RemotingCommandDecoder(int maxFrameLength) {
        super(maxFrameLength, 0, 4, 0, 4);
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        ByteBuf frame = (ByteBuf) super.decode(ctx, in);
        if (frame == null) {
            return null;
        }
        try {
            return RemotingCommand.decode(frame);
        } finally {
            frame.release();
        }
    }
}

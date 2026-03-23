package com.minikafka.server.network

import com.minikafka.protocol.header.ResponseHeader
import com.minikafka.protocol.types.KafkaWritable
import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.handler.codec.MessageToByteEncoder

class KafkaResponseEncoder : MessageToByteEncoder<KafkaResponse>() {

    override fun encode(ctx: ChannelHandlerContext, msg: KafkaResponse, out: ByteBuf) {
        // Reserve 4 bytes for the length prefix
        val lengthIndex = out.writerIndex()
        out.writeInt(0)

        val bodyStart = out.writerIndex()
        val writable = KafkaWritable(out)
        ResponseHeader.write(writable, msg.correlationId, msg.headerVersion)
        out.writeBytes(msg.body)

        // Write actual length (excluding the 4-byte length field itself)
        val totalLength = out.writerIndex() - bodyStart
        out.setInt(lengthIndex, totalLength)

        msg.body.release()
    }
}

package com.minikafka.server.network

import com.minikafka.protocol.header.RequestHeader
import com.minikafka.protocol.types.KafkaReadable
import io.netty.buffer.ByteBuf
import io.netty.buffer.ByteBufUtil
import io.netty.channel.ChannelHandlerContext
import io.netty.handler.codec.MessageToMessageDecoder
import org.slf4j.LoggerFactory

// LengthFieldBasedFrameDecoder already delivers complete framed messages,
// so we use MessageToMessageDecoder<ByteBuf> here — NOT ByteToMessageDecoder.
// Using ByteToMessageDecoder after another ByteToMessageDecoder causes the
// cumulation buffer to accumulate body bytes and re-invoke decode() with garbage.
class KafkaRequestDecoder : MessageToMessageDecoder<ByteBuf>() {

    private val logger = LoggerFactory.getLogger(KafkaRequestDecoder::class.java)

    override fun decode(ctx: ChannelHandlerContext, buf: ByteBuf, out: MutableList<Any>) {
        val startIdx = buf.readerIndex()
        val totalBytes = buf.readableBytes()
        // Log first 80 bytes as hex for debugging
        val previewLen = minOf(totalBytes, 80)
        val previewBytes = ByteArray(previewLen)
        buf.getBytes(startIdx, previewBytes)
        logger.debug("Incoming frame: {} bytes, hex: {}", totalBytes, previewBytes.joinToString(" ") { "%02X".format(it) })

        val readable = KafkaReadable(buf)
        val header = RequestHeader.parse(readable)
        logger.debug("Parsed header: apiKey={} apiVersion={} correlationId={} clientId={} headerVersion={}", header.apiKey, header.apiVersion, header.correlationId, header.clientId, header.headerVersion)
        // The remaining bytes in buf after header parsing are the body
        val body = buf.readRetainedSlice(buf.readableBytes())
        out.add(KafkaRequest(header = header, body = body))
    }
}

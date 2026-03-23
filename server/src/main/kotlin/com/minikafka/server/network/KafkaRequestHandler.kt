package com.minikafka.server.network

import com.minikafka.server.handler.RequestRouter
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import org.slf4j.LoggerFactory

class KafkaRequestHandler(private val requestRouter: RequestRouter) : ChannelInboundHandlerAdapter() {

    private val logger = LoggerFactory.getLogger(KafkaRequestHandler::class.java)

    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        if (msg !is KafkaRequest) {
            ctx.fireChannelRead(msg)
            return
        }

        val requestCtx = RequestContext(header = msg.header, channelContext = ctx)
        try {
            val response = requestRouter.route(msg, requestCtx)
            // Use channel().writeAndFlush() to start from the tail so KafkaResponseEncoder
            // (added after this handler) is invoked. ctx.writeAndFlush() propagates towards
            // the head and skips handlers added after this one.
            ctx.channel().writeAndFlush(response)
        } catch (e: Exception) {
            logger.error("Unexpected error processing request", e)
            ctx.close()
        } finally {
            msg.body.release()
        }
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        logger.error("Channel exception", cause)
        ctx.close()
    }
}

package com.minikafka.server.network

import com.minikafka.protocol.header.RequestHeader
import io.netty.channel.ChannelHandlerContext

data class RequestContext(
    val header: RequestHeader,
    val channelContext: ChannelHandlerContext
)

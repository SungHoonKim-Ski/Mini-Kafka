package com.minikafka.server.network

import com.minikafka.protocol.header.RequestHeader
import io.netty.buffer.ByteBuf

data class KafkaRequest(
    val header: RequestHeader,
    val body: ByteBuf
)

package com.minikafka.server.network

import io.netty.buffer.ByteBuf

data class KafkaResponse(
    val correlationId: Int,
    val headerVersion: Short,
    val body: ByteBuf
)

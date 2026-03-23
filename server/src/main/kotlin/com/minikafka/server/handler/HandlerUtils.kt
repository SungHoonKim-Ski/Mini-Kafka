package com.minikafka.server.handler

import com.minikafka.protocol.types.KafkaWritable
import com.minikafka.server.network.KafkaResponse
import io.netty.buffer.Unpooled

fun buildResponse(correlationId: Int, headerVersion: Short, writer: (KafkaWritable) -> Unit): KafkaResponse {
    val buf = Unpooled.buffer()
    val writable = KafkaWritable(buf)
    writer(writable)
    return KafkaResponse(correlationId = correlationId, headerVersion = headerVersion, body = buf)
}

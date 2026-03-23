package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.message.HeartbeatRequest
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.coordinator.GroupCoordinator
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext

class HeartbeatHandler(private val coordinator: GroupCoordinator) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.HEARTBEAT

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.HEARTBEAT.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val heartbeatRequest = HeartbeatRequest.readFrom(readable, version)

        val response = coordinator.handleHeartbeat(heartbeatRequest)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

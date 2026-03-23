package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.message.OffsetCommitRequest
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.coordinator.GroupCoordinator
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext

class OffsetCommitHandler(private val coordinator: GroupCoordinator) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.OFFSET_COMMIT

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.OFFSET_COMMIT.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val commitRequest = OffsetCommitRequest.readFrom(readable, version)

        val response = coordinator.handleOffsetCommit(commitRequest)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

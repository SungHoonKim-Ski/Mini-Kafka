package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.message.OffsetFetchRequest
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.coordinator.GroupCoordinator
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext

class OffsetFetchHandler(private val coordinator: GroupCoordinator) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.OFFSET_FETCH

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.OFFSET_FETCH.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val fetchRequest = OffsetFetchRequest.readFrom(readable, version)

        val response = coordinator.handleOffsetFetch(fetchRequest)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

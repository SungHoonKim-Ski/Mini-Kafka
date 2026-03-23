package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.FindCoordinatorRequest
import com.minikafka.protocol.message.FindCoordinatorResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.BrokerConfig
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext

class FindCoordinatorHandler(private val config: BrokerConfig) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.FIND_COORDINATOR

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.FIND_COORDINATOR.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val findCoordRequest = FindCoordinatorRequest.readFrom(readable, version)

        val response = FindCoordinatorResponse(
            errorCode = ErrorCode.NONE.code,
            nodeId = config.nodeId,
            host = config.host,
            port = config.port,
            coordinatorKey = findCoordRequest.key,
            coordinatorKeys = findCoordRequest.coordinatorKeys
        )

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

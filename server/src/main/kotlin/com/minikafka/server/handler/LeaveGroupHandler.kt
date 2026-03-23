package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.message.LeaveGroupRequest
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.coordinator.GroupCoordinator
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext

class LeaveGroupHandler(private val coordinator: GroupCoordinator) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.LEAVE_GROUP

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.LEAVE_GROUP.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val leaveRequest = LeaveGroupRequest.readFrom(readable, version)

        val response = coordinator.handleLeaveGroup(leaveRequest)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

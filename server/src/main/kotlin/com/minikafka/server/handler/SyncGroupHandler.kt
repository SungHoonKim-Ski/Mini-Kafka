package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.message.SyncGroupRequest
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.coordinator.GroupCoordinator
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import java.util.concurrent.CompletableFuture

class SyncGroupHandler(private val coordinator: GroupCoordinator) : AsyncRequestHandler {

    override val apiKey: ApiKey = ApiKey.SYNC_GROUP

    override fun handleAsync(request: KafkaRequest, ctx: RequestContext): CompletableFuture<KafkaResponse> {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.SYNC_GROUP.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val syncRequest = SyncGroupRequest.readFrom(readable, version)

        return coordinator.handleSyncGroup(syncRequest).thenApply { response ->
            buildResponse(header.correlationId, responseHeaderVersion) { writable ->
                response.writeTo(writable, version)
            }
        }
    }
}

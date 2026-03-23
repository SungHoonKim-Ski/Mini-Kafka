package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import java.util.concurrent.CompletableFuture

interface RequestHandler {
    val apiKey: ApiKey
    fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse
}

interface AsyncRequestHandler : RequestHandler {
    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse =
        handleAsync(request, ctx).get()
    fun handleAsync(request: KafkaRequest, ctx: RequestContext): CompletableFuture<KafkaResponse>
}

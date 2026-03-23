package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.DeleteTopicsRequest
import com.minikafka.protocol.message.DeleteTopicsResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import com.minikafka.server.topic.TopicManager

class DeleteTopicsHandler(private val topicManager: TopicManager) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.DELETE_TOPICS

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.DELETE_TOPICS.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val deleteRequest = DeleteTopicsRequest.readFrom(readable, version)

        val results = deleteRequest.topicNames.map { name ->
            val deleted = topicManager.deleteTopic(name)
            DeleteTopicsResponse.DeletableTopicResult(
                name = name,
                errorCode = if (deleted) ErrorCode.NONE.code else ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code
            )
        }

        val response = DeleteTopicsResponse(responses = results)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

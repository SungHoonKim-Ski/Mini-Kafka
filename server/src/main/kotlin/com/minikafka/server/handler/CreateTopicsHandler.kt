package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.CreateTopicsRequest
import com.minikafka.protocol.message.CreateTopicsResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import com.minikafka.server.topic.TopicManager

class CreateTopicsHandler(private val topicManager: TopicManager) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.CREATE_TOPICS

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.CREATE_TOPICS.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val createRequest = CreateTopicsRequest.readFrom(readable, version)

        val results = createRequest.topics.map { topic ->
            if (createRequest.validateOnly) {
                CreateTopicsResponse.CreatableTopicResult(
                    name = topic.name,
                    errorCode = ErrorCode.NONE.code,
                    numPartitions = topic.numPartitions,
                    replicationFactor = topic.replicationFactor
                )
            } else if (topicManager.getTopic(topic.name) != null) {
                CreateTopicsResponse.CreatableTopicResult(
                    name = topic.name,
                    errorCode = ErrorCode.TOPIC_ALREADY_EXISTS.code,
                    errorMessage = "Topic '${topic.name}' already exists."
                )
            } else {
                val numPartitions = if (topic.numPartitions > 0) topic.numPartitions else 1
                topicManager.getOrCreateTopic(topic.name, numPartitions)
                CreateTopicsResponse.CreatableTopicResult(
                    name = topic.name,
                    errorCode = ErrorCode.NONE.code,
                    numPartitions = numPartitions,
                    replicationFactor = topic.replicationFactor
                )
            }
        }

        val response = CreateTopicsResponse(topics = results)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

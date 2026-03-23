package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.ListOffsetsRequest
import com.minikafka.protocol.message.ListOffsetsResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import com.minikafka.storage.LogManager
import com.minikafka.storage.TopicPartition

class ListOffsetsHandler(
    private val logManager: LogManager
) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.LIST_OFFSETS

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.LIST_OFFSETS.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val listOffsetsRequest = ListOffsetsRequest.readFrom(readable, version)

        val topicResponses = listOffsetsRequest.topics.map { topic ->
            val partitionResponses = topic.partitions.map { partition ->
                val tp = TopicPartition(topic.name, partition.partitionIndex)
                val log = logManager.getLog(tp)

                if (log == null) {
                    ListOffsetsResponse.ListOffsetsPartitionResponse(
                        partitionIndex = partition.partitionIndex,
                        errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                        timestamp = -1L,
                        offset = -1L
                    )
                } else {
                    val offset = when (partition.timestamp) {
                        -1L -> log.logEndOffset()       // latest
                        -2L -> log.logStartOffset()     // earliest
                        else -> log.getOffsetByTimestamp(partition.timestamp) ?: -1L
                    }
                    ListOffsetsResponse.ListOffsetsPartitionResponse(
                        partitionIndex = partition.partitionIndex,
                        errorCode = ErrorCode.NONE.code,
                        timestamp = partition.timestamp,
                        offset = offset
                    )
                }
            }
            ListOffsetsResponse.ListOffsetsTopicResponse(name = topic.name, partitions = partitionResponses)
        }

        val response = ListOffsetsResponse(topics = topicResponses)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}

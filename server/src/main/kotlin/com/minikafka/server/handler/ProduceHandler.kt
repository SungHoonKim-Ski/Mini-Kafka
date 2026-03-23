package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.ProduceRequest
import com.minikafka.protocol.message.ProduceResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.BrokerConfig
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import com.minikafka.server.topic.TopicManager
import com.minikafka.storage.LogManager
import com.minikafka.storage.TopicPartition
import io.netty.buffer.ByteBufUtil

/**
 * Handles Produce requests -- the zero-copy write path.
 *
 * Records arrive as raw RecordBatch bytes (a retained ByteBuf slice from the network buffer).
 * The handler extracts the bytes via [ByteBufUtil.getBytes] and appends them directly
 * to the log segment, avoiding any intermediate deserialization of individual records.
 */
class ProduceHandler(
    private val config: BrokerConfig,
    private val topicManager: TopicManager,
    private val logManager: LogManager
) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.PRODUCE

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.PRODUCE.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val produceRequest = ProduceRequest.readFrom(readable, version)

        val topicResponses = produceRequest.topicData.map { topicData ->
            handleTopic(topicData)
        }

        val response = ProduceResponse(responses = topicResponses)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }

    private fun handleTopic(topicData: ProduceRequest.TopicProduceData): ProduceResponse.TopicProduceResponse {
        val topicName = topicData.name

        // Check topic existence / auto-create before processing partitions
        val topicExists = topicManager.getTopic(topicName) != null
        if (!topicExists) {
            if (config.autoCreateTopicsEnable) {
                topicManager.getOrCreateTopic(topicName, config.numPartitions)
            } else {
                val errorPartitions = topicData.partitionData.map { partData ->
                    ProduceResponse.PartitionProduceResponse(
                        index = partData.index,
                        errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                        baseOffset = -1L
                    )
                }
                return ProduceResponse.TopicProduceResponse(name = topicName, partitionResponses = errorPartitions)
            }
        }

        val partitionResponses = topicData.partitionData.map { partData ->
            handlePartition(topicName, partData)
        }

        return ProduceResponse.TopicProduceResponse(name = topicName, partitionResponses = partitionResponses)
    }

    private fun handlePartition(
        topicName: String,
        partData: ProduceRequest.PartitionProduceData
    ): ProduceResponse.PartitionProduceResponse {
        val partitionIndex = partData.index
        val recordsBuf = partData.records

        if (recordsBuf == null || recordsBuf.readableBytes() == 0) {
            return ProduceResponse.PartitionProduceResponse(
                index = partitionIndex,
                errorCode = ErrorCode.INVALID_REQUEST.code,
                baseOffset = -1L
            )
        }

        return try {
            val tp = TopicPartition(topicName, partitionIndex)
            val log = logManager.getOrCreateLog(tp)
            val recordBytes = ByteBufUtil.getBytes(recordsBuf)
            val baseOffset = log.append(recordBytes)

            ProduceResponse.PartitionProduceResponse(
                index = partitionIndex,
                errorCode = ErrorCode.NONE.code,
                baseOffset = baseOffset,
                logStartOffset = log.logStartOffset()
            )
        } catch (e: Exception) {
            ProduceResponse.PartitionProduceResponse(
                index = partitionIndex,
                errorCode = ErrorCode.UNKNOWN_SERVER_ERROR.code,
                baseOffset = -1L
            )
        }
    }
}

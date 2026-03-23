package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.MetadataRequest
import com.minikafka.protocol.message.MetadataResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.BrokerConfig
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import com.minikafka.server.topic.TopicInfo
import com.minikafka.server.topic.TopicManager
import org.slf4j.LoggerFactory

class MetadataHandler(
    private val config: BrokerConfig,
    private val topicManager: TopicManager
) : RequestHandler {

    private val logger = LoggerFactory.getLogger(MetadataHandler::class.java)

    override val apiKey: ApiKey = ApiKey.METADATA

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.METADATA.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val metadataRequest = MetadataRequest.readFrom(readable, version)
        logger.debug("MetadataRequest v{}: topics={} allowAutoCreate={}", version, metadataRequest.topics?.map { it.name }, metadataRequest.allowAutoTopicCreation)

        val broker = MetadataResponse.BrokerMetadata(
            nodeId = config.nodeId,
            host = config.host,
            port = config.port
        )

        val requestedTopics = metadataRequest.topics
        val topicMetadatas: List<MetadataResponse.TopicMetadata> = when {
            requestedTopics == null -> {
                // Return all topics
                topicManager.allTopics().values.map { buildTopicMetadata(it) }
            }
            else -> {
                requestedTopics.mapNotNull { requestTopic ->
                    val name = requestTopic.name ?: return@mapNotNull null
                    val topicInfo = topicManager.getTopic(name)
                        ?: if (config.autoCreateTopicsEnable && metadataRequest.allowAutoTopicCreation) {
                            topicManager.getOrCreateTopic(name, config.numPartitions)
                        } else {
                            return@mapNotNull MetadataResponse.TopicMetadata(
                                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                                name = name,
                                partitions = emptyList()
                            )
                        }
                    buildTopicMetadata(topicInfo)
                }
            }
        }

        val response = MetadataResponse(
            brokers = listOf(broker),
            clusterId = "mini-kafka-cluster",
            controllerId = config.nodeId,
            topics = topicMetadatas
        )

        logger.debug("MetadataResponse v{}: brokers={}, topics={}", version, response.brokers, response.topics.map { "${it.name}:err=${it.errorCode}:parts=${it.partitions.size}" })

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }

    private fun buildTopicMetadata(topicInfo: TopicInfo): MetadataResponse.TopicMetadata {
        val partitions = topicInfo.partitions.values.map { partition ->
            MetadataResponse.PartitionMetadata(
                errorCode = ErrorCode.NONE.code,
                partitionIndex = partition.index,
                leaderId = partition.leaderId,
                leaderEpoch = partition.leaderEpoch,
                replicaNodes = listOf(0),
                isrNodes = listOf(0),
                offlineReplicas = emptyList()
            )
        }
        return MetadataResponse.TopicMetadata(
            errorCode = ErrorCode.NONE.code,
            name = topicInfo.name,
            isInternal = topicInfo.isInternal,
            partitions = partitions
        )
    }
}

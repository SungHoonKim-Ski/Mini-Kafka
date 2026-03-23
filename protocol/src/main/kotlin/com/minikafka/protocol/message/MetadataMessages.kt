package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

/**
 * Metadata request (API key 3) -- cluster topology discovery.
 *
 * Returns broker endpoints, topic/partition layout, leader assignments, and ISR state.
 * - v4+: [allowAutoTopicCreation] flag.
 * - v8+ (KIP-430): [includeTopicAuthorizedOperations] / ClusterAuthorizedOperations.
 * - v10+ (KIP-516): TopicId (UUID) added to topic entries.
 * - v11+: ClusterAuthorizedOperations removed.
 */
data class MetadataRequest(
    val topics: List<MetadataRequestTopic>?,  // null = all topics
    val allowAutoTopicCreation: Boolean = true,
    val includeClusterAuthorizedOperations: Boolean = false,
    val includeTopicAuthorizedOperations: Boolean = false
) {
    data class MetadataRequestTopic(val name: String?)

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): MetadataRequest {
            val flexible = ApiKey.METADATA.isFlexible(version)
            val topicCount = readable.readArrayLength(flexible)

            val topics = if (topicCount < 0) null else (0 until topicCount).map {
                // v10+ (KIP-516): TopicId (UUID, 16 bytes) precedes Name
                if (version >= 10) readable.skipBytes(16)
                val name = readable.readString(flexible)
                if (flexible) readable.skipTaggedFields()
                MetadataRequestTopic(name)
            }

            val allowAutoTopicCreation = if (version >= 4) readable.readBoolean() else true
            // v8+ (KIP-430): IncludeClusterAuthorizedOperations (removed in v11+, KIP-700)
            val includeClusterAuth = if (version in 8..10) readable.readBoolean() else false
            // v8+ (KIP-430): IncludeTopicAuthorizedOperations
            val includeTopicAuth = if (version >= 8) readable.readBoolean() else false

            if (flexible) readable.skipTaggedFields()

            return MetadataRequest(topics, allowAutoTopicCreation, includeClusterAuth, includeTopicAuth)
        }
    }
}

/**
 * Metadata response -- broker list, cluster ID, controller, and per-topic partition layout.
 */
data class MetadataResponse(
    val throttleTimeMs: Int = 0,
    val brokers: List<BrokerMetadata>,
    val clusterId: String? = null,
    val controllerId: Int = 0,
    val topics: List<TopicMetadata>
) {
    data class BrokerMetadata(
        val nodeId: Int,
        val host: String,
        val port: Int,
        val rack: String? = null
    )

    data class TopicMetadata(
        val errorCode: Short,
        val name: String?,
        val isInternal: Boolean = false,
        val partitions: List<PartitionMetadata>
    )

    data class PartitionMetadata(
        val errorCode: Short,
        val partitionIndex: Int,
        val leaderId: Int,
        val leaderEpoch: Int = 0,
        val replicaNodes: List<Int> = listOf(0),
        val isrNodes: List<Int> = listOf(0),
        val offlineReplicas: List<Int> = emptyList()
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.METADATA.isFlexible(version)

        if (version >= 3) writable.writeInt32(throttleTimeMs)

        // Brokers
        writable.writeArrayLength(brokers.size, flexible)
        for (broker in brokers) {
            writable.writeInt32(broker.nodeId)
            writable.writeString(broker.host, flexible)
            writable.writeInt32(broker.port)
            if (version >= 1) writable.writeNullableString(broker.rack, flexible)
            if (flexible) writable.writeEmptyTaggedFields()
        }

        if (version >= 2) writable.writeNullableString(clusterId, flexible)
        if (version >= 1) writable.writeInt32(controllerId)

        // Topics
        writable.writeArrayLength(topics.size, flexible)
        for (topic in topics) {
            writable.writeInt16(topic.errorCode)
            writable.writeString(topic.name, flexible)
            // v10+: TopicId (uuid = 16 zero bytes; we don't track real UUIDs)
            if (version >= 10) writable.writeRawBytes(ByteArray(16))
            if (version >= 1) writable.writeBoolean(topic.isInternal)

            // Partitions
            writable.writeArrayLength(topic.partitions.size, flexible)
            for (part in topic.partitions) {
                writable.writeInt16(part.errorCode)
                writable.writeInt32(part.partitionIndex)
                writable.writeInt32(part.leaderId)
                if (version >= 7) writable.writeInt32(part.leaderEpoch)

                // Replica nodes
                writable.writeArrayLength(part.replicaNodes.size, flexible)
                for (r in part.replicaNodes) writable.writeInt32(r)

                // ISR nodes
                writable.writeArrayLength(part.isrNodes.size, flexible)
                for (r in part.isrNodes) writable.writeInt32(r)

                if (version >= 5) {
                    writable.writeArrayLength(part.offlineReplicas.size, flexible)
                    for (r in part.offlineReplicas) writable.writeInt32(r)
                }

                if (flexible) writable.writeEmptyTaggedFields()
            }

            // v8+ (KIP-430): TopicAuthorizedOperations bitmask; MIN_VALUE = not requested
            if (version >= 8) writable.writeInt32(Int.MIN_VALUE)

            if (flexible) writable.writeEmptyTaggedFields()
        }

        // v8-10 (KIP-430): ClusterAuthorizedOperations (removed in v11+, KIP-700)
        if (version in 8..10) writable.writeInt32(Int.MIN_VALUE)

        if (flexible) writable.writeEmptyTaggedFields()
    }
}

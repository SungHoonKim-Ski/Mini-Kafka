package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

// ── OffsetCommit ──

/**
 * OffsetCommit request (API key 8) -- persists consumer group offsets to the coordinator.
 *
 * Offsets are stored in the internal `__consumer_offsets` topic, keyed by group+topic+partition.
 *
 * - v1+: generationId/memberId for group-aware commits.
 * - v2-4: retentionTimeMs (removed in v5+, retention managed by broker config).
 * - v6+ (KIP-320): [committedLeaderEpoch] for fencing stale commits.
 * - v7+ (KIP-345): [groupInstanceId] for static membership.
 */
data class OffsetCommitRequest(
    val groupId: String,
    val generationId: Int = -1,
    val memberId: String = "",
    val groupInstanceId: String? = null,
    val retentionTimeMs: Long = -1,
    val topics: List<OffsetCommitTopic>
) {
    data class OffsetCommitTopic(
        val name: String,
        val partitions: List<OffsetCommitPartition>
    )

    data class OffsetCommitPartition(
        val partitionIndex: Int,
        val committedOffset: Long,
        val committedLeaderEpoch: Int = -1,
        val committedMetadata: String? = null
    )

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): OffsetCommitRequest {
            val flexible = ApiKey.OFFSET_COMMIT.isFlexible(version)
            val groupId = readable.readString(flexible)!!
            val generationId = if (version >= 1) readable.readInt32() else -1
            val memberId = if (version >= 1) readable.readString(flexible)!! else ""
            val groupInstanceId = if (version >= 7) readable.readNullableString(flexible) else null
            val retentionTimeMs = if (version in 2..4) readable.readInt64() else -1

            val topicCount = readable.readArrayLength(flexible)
            val topics = (0 until topicCount).map {
                val name = readable.readString(flexible)!!
                val partCount = readable.readArrayLength(flexible)
                val partitions = (0 until partCount).map {
                    val partIndex = readable.readInt32()
                    val offset = readable.readInt64()
                    // v6+ (KIP-320): committedLeaderEpoch for fencing stale offset commits
                    val epoch = if (version >= 6) readable.readInt32() else -1
                    val metadata = readable.readNullableString(flexible)
                    if (flexible) readable.skipTaggedFields()
                    OffsetCommitPartition(partIndex, offset, epoch, metadata)
                }
                if (flexible) readable.skipTaggedFields()
                OffsetCommitTopic(name, partitions)
            }

            if (flexible) readable.skipTaggedFields()
            return OffsetCommitRequest(groupId, generationId, memberId, groupInstanceId, retentionTimeMs, topics)
        }
    }
}

data class OffsetCommitResponse(
    val throttleTimeMs: Int = 0,
    val topics: List<OffsetCommitTopicResponse>
) {
    data class OffsetCommitTopicResponse(
        val name: String,
        val partitions: List<OffsetCommitPartitionResponse>
    )

    data class OffsetCommitPartitionResponse(
        val partitionIndex: Int,
        val errorCode: Short
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.OFFSET_COMMIT.isFlexible(version)
        if (version >= 3) writable.writeInt32(throttleTimeMs)

        writable.writeArrayLength(topics.size, flexible)
        for (topic in topics) {
            writable.writeString(topic.name, flexible)
            writable.writeArrayLength(topic.partitions.size, flexible)
            for (part in topic.partitions) {
                writable.writeInt32(part.partitionIndex)
                writable.writeInt16(part.errorCode)
                if (flexible) writable.writeEmptyTaggedFields()
            }
            if (flexible) writable.writeEmptyTaggedFields()
        }
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

// ── OffsetFetch ──

/**
 * OffsetFetch request (API key 9) -- retrieves committed consumer offsets.
 *
 * - v0-7: flat format with a single groupId + optional topics list (null = all topics).
 * - v7+ (KIP-709): requireStable flag.
 * - v8+ (KIP-709): batched format with [groups] array replacing flat groupId+topics,
 *   allowing a single request to fetch offsets for multiple consumer groups.
 */
data class OffsetFetchRequest(
    val groupId: String,
    val topics: List<OffsetFetchTopic>?,  // null = all topics (v0-7)
    val requireStable: Boolean = false,
    val groups: List<OffsetFetchGroup> = emptyList()  // v8+
) {
    data class OffsetFetchTopic(
        val name: String,
        val partitionIndexes: List<Int>
    )

    data class OffsetFetchGroup(
        val groupId: String,
        val topics: List<OffsetFetchTopic>?  // null = all topics
    )

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): OffsetFetchRequest {
            val flexible = ApiKey.OFFSET_FETCH.isFlexible(version)
            return if (version >= 8) {
                // v8+ (KIP-709): Groups[] array replaces flat groupId+topics
                val groupCount = readable.readArrayLength(flexible)
                val groups = (0 until groupCount).map {
                    val gid = readable.readString(flexible)!!
                    val topicCount = readable.readArrayLength(flexible)
                    val topics = if (topicCount < 0) null else (0 until topicCount).map {
                        val name = readable.readString(flexible)!!
                        val partCount = readable.readArrayLength(flexible)
                        val indexes = (0 until partCount).map { readable.readInt32() }
                        if (flexible) readable.skipTaggedFields()
                        OffsetFetchTopic(name, indexes)
                    }
                    if (flexible) readable.skipTaggedFields()
                    OffsetFetchGroup(gid, topics)
                }
                val requireStable = readable.readBoolean()
                if (flexible) readable.skipTaggedFields()
                OffsetFetchRequest(groupId = "", topics = null, requireStable = requireStable, groups = groups)
            } else {
                val groupId = readable.readString(flexible)!!
                val topicCount = readable.readArrayLength(flexible)
                val topics = if (topicCount < 0) null else (0 until topicCount).map {
                    val name = readable.readString(flexible)!!
                    val partCount = readable.readArrayLength(flexible)
                    val indexes = (0 until partCount).map { readable.readInt32() }
                    if (flexible) readable.skipTaggedFields()
                    OffsetFetchTopic(name, indexes)
                }
                val requireStable = if (version >= 7) readable.readBoolean() else false
                if (flexible) readable.skipTaggedFields()
                OffsetFetchRequest(groupId, topics, requireStable)
            }
        }
    }
}

data class OffsetFetchResponse(
    val throttleTimeMs: Int = 0,
    val topics: List<OffsetFetchTopicResponse> = emptyList(),
    val errorCode: Short = 0,
    val groups: List<OffsetFetchGroupResponse> = emptyList()  // v8+
) {
    data class OffsetFetchTopicResponse(
        val name: String,
        val partitions: List<OffsetFetchPartitionResponse>
    )

    data class OffsetFetchPartitionResponse(
        val partitionIndex: Int,
        val committedOffset: Long,
        val committedLeaderEpoch: Int = -1,
        val metadata: String? = null,
        val errorCode: Short
    )

    data class OffsetFetchGroupResponse(
        val groupId: String,
        val topics: List<OffsetFetchTopicResponse>,
        val errorCode: Short = 0
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.OFFSET_FETCH.isFlexible(version)
        if (version >= 3) writable.writeInt32(throttleTimeMs)

        if (version >= 8) {
            // v8+ (KIP-709): Groups[] array -- batched multi-group response
            writable.writeArrayLength(groups.size, flexible)
            for (group in groups) {
                writable.writeString(group.groupId, flexible)
                writable.writeArrayLength(group.topics.size, flexible)
                for (topic in group.topics) {
                    writable.writeString(topic.name, flexible)
                    writable.writeArrayLength(topic.partitions.size, flexible)
                    for (part in topic.partitions) {
                        writable.writeInt32(part.partitionIndex)
                        writable.writeInt64(part.committedOffset)
                        writable.writeInt32(part.committedLeaderEpoch)
                        writable.writeNullableString(part.metadata, flexible)
                        writable.writeInt16(part.errorCode)
                        if (flexible) writable.writeEmptyTaggedFields()
                    }
                    if (flexible) writable.writeEmptyTaggedFields()
                }
                writable.writeInt16(group.errorCode)
                if (flexible) writable.writeEmptyTaggedFields()
            }
            if (flexible) writable.writeEmptyTaggedFields()
        } else {
            writable.writeArrayLength(topics.size, flexible)
            for (topic in topics) {
                writable.writeString(topic.name, flexible)
                writable.writeArrayLength(topic.partitions.size, flexible)
                for (part in topic.partitions) {
                    writable.writeInt32(part.partitionIndex)
                    writable.writeInt64(part.committedOffset)
                    if (version >= 5) writable.writeInt32(part.committedLeaderEpoch)
                    writable.writeNullableString(part.metadata, flexible)
                    writable.writeInt16(part.errorCode)
                    if (flexible) writable.writeEmptyTaggedFields()
                }
                if (flexible) writable.writeEmptyTaggedFields()
            }
            if (version >= 2) writable.writeInt16(errorCode)
            if (flexible) writable.writeEmptyTaggedFields()
        }
    }
}

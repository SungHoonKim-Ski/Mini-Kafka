package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

data class ListOffsetsRequest(
    val replicaId: Int,
    val isolationLevel: Byte = 0,
    val topics: List<ListOffsetsTopic>
) {
    data class ListOffsetsTopic(
        val name: String,
        val partitions: List<ListOffsetsPartition>
    )

    data class ListOffsetsPartition(
        val partitionIndex: Int,
        val currentLeaderEpoch: Int = -1,
        val timestamp: Long  // -1 = latest, -2 = earliest
    )

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): ListOffsetsRequest {
            val flexible = ApiKey.LIST_OFFSETS.isFlexible(version)

            val replicaId = readable.readInt32()
            val isolationLevel = if (version >= 2) readable.readInt8() else 0

            val topicCount = readable.readArrayLength(flexible)
            val topics = (0 until topicCount).map {
                val name = readable.readString(flexible)!!
                val partCount = readable.readArrayLength(flexible)
                val partitions = (0 until partCount).map {
                    val partIndex = readable.readInt32()
                    val epoch = if (version >= 4) readable.readInt32() else -1
                    val timestamp = readable.readInt64()
                    if (flexible) readable.skipTaggedFields()
                    ListOffsetsPartition(partIndex, epoch, timestamp)
                }
                if (flexible) readable.skipTaggedFields()
                ListOffsetsTopic(name, partitions)
            }

            if (flexible) readable.skipTaggedFields()
            return ListOffsetsRequest(replicaId, isolationLevel, topics)
        }
    }
}

data class ListOffsetsResponse(
    val throttleTimeMs: Int = 0,
    val topics: List<ListOffsetsTopicResponse>
) {
    data class ListOffsetsTopicResponse(
        val name: String,
        val partitions: List<ListOffsetsPartitionResponse>
    )

    data class ListOffsetsPartitionResponse(
        val partitionIndex: Int,
        val errorCode: Short,
        val timestamp: Long = -1,
        val offset: Long = -1,
        val leaderEpoch: Int = -1
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.LIST_OFFSETS.isFlexible(version)

        if (version >= 2) writable.writeInt32(throttleTimeMs)

        writable.writeArrayLength(topics.size, flexible)
        for (topic in topics) {
            writable.writeString(topic.name, flexible)
            writable.writeArrayLength(topic.partitions.size, flexible)
            for (part in topic.partitions) {
                writable.writeInt32(part.partitionIndex)
                writable.writeInt16(part.errorCode)
                writable.writeInt64(part.timestamp)
                writable.writeInt64(part.offset)
                if (version >= 4) writable.writeInt32(part.leaderEpoch)
                if (flexible) writable.writeEmptyTaggedFields()
            }
            if (flexible) writable.writeEmptyTaggedFields()
        }

        if (flexible) writable.writeEmptyTaggedFields()
    }
}

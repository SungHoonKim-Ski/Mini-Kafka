package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

// ── CreateTopics ──

data class CreateTopicsRequest(
    val topics: List<CreatableTopic>,
    val timeoutMs: Int = 60000,
    val validateOnly: Boolean = false
) {
    data class CreatableTopic(
        val name: String,
        val numPartitions: Int,
        val replicationFactor: Short,
        val assignments: List<CreatableReplicaAssignment> = emptyList(),
        val configs: List<CreateableTopicConfig> = emptyList()
    )

    data class CreatableReplicaAssignment(val partitionIndex: Int, val brokerIds: List<Int>)
    data class CreateableTopicConfig(val name: String, val value: String?)

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): CreateTopicsRequest {
            val flexible = ApiKey.CREATE_TOPICS.isFlexible(version)

            val topicCount = readable.readArrayLength(flexible)
            val topics = (0 until topicCount).map {
                val name = readable.readString(flexible)!!
                val numPartitions = readable.readInt32()
                val replicationFactor = readable.readInt16()

                val assignCount = readable.readArrayLength(flexible)
                val assignments = (0 until assignCount).map {
                    val partIndex = readable.readInt32()
                    val brokerCount = readable.readArrayLength(flexible)
                    val brokerIds = (0 until brokerCount).map { readable.readInt32() }
                    if (flexible) readable.skipTaggedFields()
                    CreatableReplicaAssignment(partIndex, brokerIds)
                }

                val configCount = readable.readArrayLength(flexible)
                val configs = (0 until configCount).map {
                    val cname = readable.readString(flexible)!!
                    val cvalue = readable.readNullableString(flexible)
                    if (flexible) readable.skipTaggedFields()
                    CreateableTopicConfig(cname, cvalue)
                }

                if (flexible) readable.skipTaggedFields()
                CreatableTopic(name, numPartitions, replicationFactor, assignments, configs)
            }

            val timeoutMs = readable.readInt32()
            val validateOnly = if (version >= 1) readable.readBoolean() else false
            if (flexible) readable.skipTaggedFields()

            return CreateTopicsRequest(topics, timeoutMs, validateOnly)
        }
    }
}

data class CreateTopicsResponse(
    val throttleTimeMs: Int = 0,
    val topics: List<CreatableTopicResult>
) {
    data class CreatableTopicResult(
        val name: String,
        val errorCode: Short,
        val errorMessage: String? = null,
        val numPartitions: Int = -1,
        val replicationFactor: Short = -1
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.CREATE_TOPICS.isFlexible(version)
        if (version >= 2) writable.writeInt32(throttleTimeMs)

        writable.writeArrayLength(topics.size, flexible)
        for (topic in topics) {
            writable.writeString(topic.name, flexible)
            // v7+: TopicId (UUID = 16 zero bytes; we don't track real UUIDs)
            if (version >= 7) writable.writeRawBytes(ByteArray(16))
            writable.writeInt16(topic.errorCode)
            if (version >= 1) writable.writeNullableString(topic.errorMessage, flexible)
            if (version >= 5) {
                writable.writeInt32(topic.numPartitions)
                writable.writeInt16(topic.replicationFactor)
                // v5+: Configs compact array (empty — we don't return per-topic config)
                writable.writeArrayLength(0, flexible)
            }
            if (flexible) writable.writeEmptyTaggedFields()
        }
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

// ── DeleteTopics ──

data class DeleteTopicsRequest(
    val topicNames: List<String>,
    val timeoutMs: Int = 60000
) {
    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): DeleteTopicsRequest {
            val flexible = ApiKey.DELETE_TOPICS.isFlexible(version)
            val count = readable.readArrayLength(flexible)
            val names = (0 until count).map { readable.readString(flexible)!! }
            val timeoutMs = readable.readInt32()
            if (flexible) readable.skipTaggedFields()
            return DeleteTopicsRequest(names, timeoutMs)
        }
    }
}

data class DeleteTopicsResponse(
    val throttleTimeMs: Int = 0,
    val responses: List<DeletableTopicResult>
) {
    data class DeletableTopicResult(
        val name: String,
        val errorCode: Short
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.DELETE_TOPICS.isFlexible(version)
        if (version >= 1) writable.writeInt32(throttleTimeMs)

        writable.writeArrayLength(responses.size, flexible)
        for (resp in responses) {
            writable.writeString(resp.name, flexible)
            // v6+: TopicId (UUID = 16 zero bytes; we don't track real UUIDs)
            if (version >= 6) writable.writeRawBytes(ByteArray(16))
            writable.writeInt16(resp.errorCode)
            // v5+: ErrorMessage (nullable string)
            if (version >= 5) writable.writeNullableString(null, flexible)
            if (flexible) writable.writeEmptyTaggedFields()
        }
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

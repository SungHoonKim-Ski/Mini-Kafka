package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable
import io.netty.buffer.ByteBuf

/**
 * Produce request (API key 0) -- write records to topic partitions.
 *
 * Records arrive as raw RecordBatch bytes in [PartitionProduceData.records], which is a
 * zero-copy retained slice of the network [ByteBuf]. The broker appends these bytes
 * directly to the log segment without re-serialization.
 *
 * - v3+ (KIP-98): transactionalId for exactly-once semantics.
 * - v9+ (KIP-482): flexible versions with tagged fields.
 */
data class ProduceRequest(
    val transactionalId: String? = null,
    val acks: Short,
    val timeoutMs: Int,
    val topicData: List<TopicProduceData>
) {
    data class TopicProduceData(
        val name: String,
        val partitionData: List<PartitionProduceData>
    )

    data class PartitionProduceData(
        val index: Int,
        val records: ByteBuf?  // Raw RecordBatch bytes — zero-copy
    )

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): ProduceRequest {
            val flexible = ApiKey.PRODUCE.isFlexible(version)

            val transactionalId = if (version >= 3) readable.readNullableString(flexible) else null
            val acks = readable.readInt16()
            val timeoutMs = readable.readInt32()

            val topicCount = readable.readArrayLength(flexible)
            val topicData = (0 until topicCount).map {
                val topicName = readable.readString(flexible)!!
                val partCount = readable.readArrayLength(flexible)
                val partitions = (0 until partCount).map {
                    val partIndex = readable.readInt32()
                    val records = readable.readRecords(flexible)
                    if (flexible) readable.skipTaggedFields()
                    PartitionProduceData(partIndex, records)
                }
                if (flexible) readable.skipTaggedFields()
                TopicProduceData(topicName, partitions)
            }

            if (flexible) readable.skipTaggedFields()

            return ProduceRequest(transactionalId, acks, timeoutMs, topicData)
        }
    }
}

/**
 * Produce response -- per-partition base offset, error code, and append timestamps.
 */
data class ProduceResponse(
    val responses: List<TopicProduceResponse>,
    val throttleTimeMs: Int = 0
) {
    data class TopicProduceResponse(
        val name: String,
        val partitionResponses: List<PartitionProduceResponse>
    )

    data class PartitionProduceResponse(
        val index: Int,
        val errorCode: Short,
        val baseOffset: Long,
        val logAppendTimeMs: Long = -1,
        val logStartOffset: Long = -1
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.PRODUCE.isFlexible(version)

        writable.writeArrayLength(responses.size, flexible)
        for (topicResp in responses) {
            writable.writeString(topicResp.name, flexible)
            writable.writeArrayLength(topicResp.partitionResponses.size, flexible)
            for (partResp in topicResp.partitionResponses) {
                writable.writeInt32(partResp.index)
                writable.writeInt16(partResp.errorCode)
                writable.writeInt64(partResp.baseOffset)
                if (version >= 2) writable.writeInt64(partResp.logAppendTimeMs)
                if (version >= 5) writable.writeInt64(partResp.logStartOffset)
                // v8+ (KIP-467): per-record error details and batch-level error message
                if (version >= 8) {
                    writable.writeArrayLength(0, flexible)  // RecordErrors: empty (no per-record errors)
                    writable.writeNullableString(null, flexible)  // ErrorMessage: null
                }
                if (flexible) writable.writeEmptyTaggedFields()
            }
            if (flexible) writable.writeEmptyTaggedFields()
        }

        if (version >= 1) writable.writeInt32(throttleTimeMs)
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

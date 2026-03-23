package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable
import io.netty.buffer.ByteBuf

/**
 * Fetch request (API key 1) -- read records from topic partitions with long-polling support.
 *
 * The broker holds the response until [minBytes] of data is available or [maxWaitMs] elapses,
 * implementing the "purgatory" delayed-response pattern for efficient consumer polling.
 *
 * - v3+: [maxBytes] total response size limit.
 * - v4+ (KIP-98): [isolationLevel] for transactional reads.
 * - v7+ (KIP-227): [sessionId]/[sessionEpoch] for incremental fetch sessions; forgotten topics.
 * - v9+ (KIP-320): currentLeaderEpoch for fencing stale partition metadata.
 * - v11+ (KIP-392): rack-aware consumer replica selection.
 * - v12+ (KIP-595): lastFetchedEpoch for leader epoch-based divergence detection.
 */
data class FetchRequest(
    val replicaId: Int = -1,
    val maxWaitMs: Int,
    val minBytes: Int,
    val maxBytes: Int = Int.MAX_VALUE,
    val isolationLevel: Byte = 0,
    val sessionId: Int = 0,
    val sessionEpoch: Int = -1,
    val topics: List<FetchTopic>
) {
    data class FetchTopic(
        val name: String,
        val partitions: List<FetchPartition>
    )

    data class FetchPartition(
        val partition: Int,
        val currentLeaderEpoch: Int = -1,
        val fetchOffset: Long,
        val lastFetchedEpoch: Int = -1,
        val logStartOffset: Long = -1,
        val partitionMaxBytes: Int
    )

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): FetchRequest {
            val flexible = ApiKey.FETCH.isFlexible(version)

            val replicaId = readable.readInt32()
            val maxWaitMs = readable.readInt32()
            val minBytes = readable.readInt32()
            val maxBytes = if (version >= 3) readable.readInt32() else Int.MAX_VALUE
            val isolationLevel = if (version >= 4) readable.readInt8() else 0
            // v7+ (KIP-227): incremental fetch sessions to reduce redundant data transfer
            val sessionId = if (version >= 7) readable.readInt32() else 0
            val sessionEpoch = if (version >= 7) readable.readInt32() else -1

            val topicCount = readable.readArrayLength(flexible)
            val topics = (0 until topicCount).map {
                val topicName = readable.readString(flexible)!!
                val partCount = readable.readArrayLength(flexible)
                val partitions = (0 until partCount).map {
                    val partition = readable.readInt32()
                    // v9+ (KIP-320): fences stale reads against old leaders
                    val currentLeaderEpoch = if (version >= 9) readable.readInt32() else -1
                    val fetchOffset = readable.readInt64()
                    // v12+ (KIP-595): epoch-based log divergence detection
                    val lastFetchedEpoch = if (version >= 12) readable.readInt32() else -1
                    val logStartOffset = if (version >= 5) readable.readInt64() else -1
                    val partitionMaxBytes = readable.readInt32()
                    if (flexible) readable.skipTaggedFields()
                    FetchPartition(partition, currentLeaderEpoch, fetchOffset, lastFetchedEpoch, logStartOffset, partitionMaxBytes)
                }
                if (flexible) readable.skipTaggedFields()
                FetchTopic(topicName, partitions)
            }

            // v7+ (KIP-227): forgotten topics -- partitions removed from the fetch session
            if (version >= 7) {
                val forgottenCount = readable.readArrayLength(flexible)
                repeat(forgottenCount) {
                    readable.readString(flexible) // topic name
                    val pCount = readable.readArrayLength(flexible)
                    repeat(pCount) { readable.readInt32() } // partition ids
                    if (flexible) readable.skipTaggedFields()
                }
            }

            // v11+ (KIP-392): rack ID for rack-aware replica selection
            if (version >= 11) readable.readString(flexible)

            if (flexible) readable.skipTaggedFields()

            return FetchRequest(replicaId, maxWaitMs, minBytes, maxBytes, isolationLevel, sessionId, sessionEpoch, topics)
        }
    }
}

/**
 * Fetch response -- per-partition records, high watermark, and transaction metadata.
 */
data class FetchResponse(
    val throttleTimeMs: Int = 0,
    val errorCode: Short = 0,
    val sessionId: Int = 0,
    val responses: List<FetchTopicResponse>
) {
    data class FetchTopicResponse(
        val name: String,
        val partitions: List<FetchPartitionResponse>
    )

    data class FetchPartitionResponse(
        val partitionIndex: Int,
        val errorCode: Short,
        val highWatermark: Long,
        val lastStableOffset: Long = -1,
        val logStartOffset: Long = -1,
        val abortedTransactions: List<AbortedTransaction>? = null,
        val preferredReadReplica: Int = -1,
        val records: ByteBuf? = null
    )

    data class AbortedTransaction(
        val producerId: Long,
        val firstOffset: Long
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.FETCH.isFlexible(version)

        if (version >= 1) writable.writeInt32(throttleTimeMs)
        if (version >= 7) {
            writable.writeInt16(errorCode)
            writable.writeInt32(sessionId)
        }

        writable.writeArrayLength(responses.size, flexible)
        for (topicResp in responses) {
            writable.writeString(topicResp.name, flexible)
            writable.writeArrayLength(topicResp.partitions.size, flexible)
            for (partResp in topicResp.partitions) {
                writable.writeInt32(partResp.partitionIndex)
                writable.writeInt16(partResp.errorCode)
                writable.writeInt64(partResp.highWatermark)
                if (version >= 4) writable.writeInt64(partResp.lastStableOffset)
                if (version >= 5) writable.writeInt64(partResp.logStartOffset)

                if (version >= 4) {
                    val aborted = partResp.abortedTransactions
                    if (aborted == null) {
                        writable.writeArrayLength(-1, flexible)
                    } else {
                        writable.writeArrayLength(aborted.size, flexible)
                        for (txn in aborted) {
                            writable.writeInt64(txn.producerId)
                            writable.writeInt64(txn.firstOffset)
                            if (flexible) writable.writeEmptyTaggedFields()
                        }
                    }
                }

                if (version >= 11) writable.writeInt32(partResp.preferredReadReplica)

                // Records
                writable.writeRecords(partResp.records, flexible)

                if (flexible) writable.writeEmptyTaggedFields()
            }
            if (flexible) writable.writeEmptyTaggedFields()
        }

        if (flexible) writable.writeEmptyTaggedFields()
    }
}

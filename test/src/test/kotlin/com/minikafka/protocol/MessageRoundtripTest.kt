package com.minikafka.protocol

import com.minikafka.protocol.message.*
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable
import io.netty.buffer.Unpooled
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/**
 * Verifies that each response message can be written to a ByteBuf and the wire
 * bytes match the expected field values when read back manually.
 *
 * We write via the message's writeTo() method, then parse the wire bytes
 * manually using KafkaReadable — this catches both encoding and decoding bugs.
 */
class MessageRoundtripTest {

    // ── ApiVersionsResponse ──────────────────────────────────────────────────

    @Test
    fun `ApiVersionsResponse v0 writes errorCode and api key list`() {
        val version: Short = 0
        val response = ApiVersionsResponse(
            errorCode = 0,
            apiKeys = listOf(
                ApiVersionsResponse.ApiVersionEntry(apiKey = 18, minVersion = 0, maxVersion = 3)
            )
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(0.toShort(), r.readInt16())       // errorCode
        assertEquals(1, r.readInt32())                  // array length (legacy, int32)
        assertEquals(18.toShort(), r.readInt16())       // apiKey
        assertEquals(0.toShort(), r.readInt16())        // minVersion
        assertEquals(3.toShort(), r.readInt16())        // maxVersion
        // v0: no throttleTimeMs, no tagged fields
        assertEquals(0, buf.readableBytes())
    }

    @Test
    fun `ApiVersionsResponse v3 writes compact array and tagged fields`() {
        val version: Short = 3
        val response = ApiVersionsResponse(
            errorCode = 0,
            apiKeys = listOf(
                ApiVersionsResponse.ApiVersionEntry(apiKey = 1, minVersion = 4, maxVersion = 12)
            ),
            throttleTimeMs = 0
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(0.toShort(), r.readInt16())        // errorCode
        // v3: compact array length = count+1 as uvarint
        assertEquals(1, r.readCompactArrayLength())     // 1 entry
        assertEquals(1.toShort(), r.readInt16())        // apiKey
        assertEquals(4.toShort(), r.readInt16())        // minVersion
        assertEquals(12.toShort(), r.readInt16())       // maxVersion
        r.skipTaggedFields()                             // entry tagged fields
        assertEquals(0, r.readInt32())                  // throttleTimeMs
        r.skipTaggedFields()                             // message tagged fields
        assertEquals(0, buf.readableBytes())
    }

    // ── MetadataResponse ─────────────────────────────────────────────────────

    @Test
    fun `MetadataResponse v1 writes brokers and topics with legacy encoding`() {
        val version: Short = 1
        val response = MetadataResponse(
            throttleTimeMs = 0,
            brokers = listOf(MetadataResponse.BrokerMetadata(nodeId = 0, host = "localhost", port = 9092)),
            clusterId = null,
            controllerId = 0,
            topics = listOf(
                MetadataResponse.TopicMetadata(
                    errorCode = 0,
                    name = "test-topic",
                    isInternal = false,
                    partitions = listOf(
                        MetadataResponse.PartitionMetadata(
                            errorCode = 0,
                            partitionIndex = 0,
                            leaderId = 0
                        )
                    )
                )
            )
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        // v1: no throttleTimeMs prefix (version >= 3 only)
        val brokerCount = r.readInt32()
        assertEquals(1, brokerCount)
        assertEquals(0, r.readInt32())          // nodeId
        assertEquals("localhost", r.readString())
        assertEquals(9092, r.readInt32())        // port
        assertNull(r.readString())               // rack (nullable, v1+)

        // clusterId: v2+ only — not present in v1
        assertEquals(0, r.readInt32())           // controllerId (v1+)

        val topicCount = r.readInt32()
        assertEquals(1, topicCount)
        assertEquals(0.toShort(), r.readInt16()) // errorCode
        assertEquals("test-topic", r.readString())
        assertEquals(false, r.readBoolean())     // isInternal (v1+)

        val partCount = r.readInt32()
        assertEquals(1, partCount)
        assertEquals(0.toShort(), r.readInt16()) // partition errorCode
        assertEquals(0, r.readInt32())           // partitionIndex
        assertEquals(0, r.readInt32())           // leaderId
        // no leaderEpoch (v7+), no offlineReplicas (v5+)
        assertEquals(1, r.readInt32())           // replicaNodes count
        assertEquals(0, r.readInt32())
        assertEquals(1, r.readInt32())           // isrNodes count
        assertEquals(0, r.readInt32())

        assertEquals(0, buf.readableBytes())
    }

    @Test
    fun `MetadataResponse v12 writes compact encoding with topic uuid and tagged fields`() {
        val version: Short = 12
        val response = MetadataResponse(
            throttleTimeMs = 100,
            brokers = listOf(MetadataResponse.BrokerMetadata(nodeId = 0, host = "localhost", port = 9092)),
            clusterId = "cluster-1",
            controllerId = 0,
            topics = listOf(
                MetadataResponse.TopicMetadata(
                    errorCode = 0,
                    name = "compact-topic",
                    partitions = emptyList()
                )
            )
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(100, r.readInt32())                      // throttleTimeMs (v3+)
        assertEquals(1, r.readCompactArrayLength())           // 1 broker
        assertEquals(0, r.readInt32())                        // nodeId
        assertEquals("localhost", r.readCompactString())
        assertEquals(9092, r.readInt32())
        assertEquals(null, r.readCompactNullableString())     // rack
        r.skipTaggedFields()                                   // broker tagged fields
        assertEquals("cluster-1", r.readCompactNullableString()) // clusterId (v2+)
        assertEquals(0, r.readInt32())                        // controllerId
        assertEquals(1, r.readCompactArrayLength())           // 1 topic
        assertEquals(0.toShort(), r.readInt16())              // topic errorCode
        assertEquals("compact-topic", r.readCompactString())
        r.skipBytes(16)                                       // topicId uuid (v10+)
        assertEquals(false, r.readBoolean())                  // isInternal (v1+)
        assertEquals(0, r.readCompactArrayLength())           // 0 partitions
        assertEquals(Int.MIN_VALUE, r.readInt32())            // topicAuthorizedOperations (v8+)
        r.skipTaggedFields()                                   // topic tagged fields
        // v8-10 only: clusterAuthorizedOperations -- NOT present in v12
        r.skipTaggedFields()                                   // message tagged fields
        assertEquals(0, buf.readableBytes())
    }

    // ── ProduceResponse ──────────────────────────────────────────────────────

    @Test
    fun `ProduceResponse v3 writes topic and partition response fields`() {
        val version: Short = 3
        val response = ProduceResponse(
            responses = listOf(
                ProduceResponse.TopicProduceResponse(
                    name = "my-topic",
                    partitionResponses = listOf(
                        ProduceResponse.PartitionProduceResponse(
                            index = 0,
                            errorCode = 0,
                            baseOffset = 5L,
                            logAppendTimeMs = -1L
                        )
                    )
                )
            ),
            throttleTimeMs = 0
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(1, r.readInt32())               // topic array count (legacy)
        assertEquals("my-topic", r.readString())
        assertEquals(1, r.readInt32())               // partition count
        assertEquals(0, r.readInt32())               // partition index
        assertEquals(0.toShort(), r.readInt16())     // errorCode
        assertEquals(5L, r.readInt64())              // baseOffset
        assertEquals(-1L, r.readInt64())             // logAppendTimeMs (v2+)
        // no logStartOffset (v5+), no RecordErrors/ErrorMessage (v8+)
        assertEquals(0, r.readInt32())               // throttleTimeMs (v1+)
        assertEquals(0, buf.readableBytes())
    }

    @Test
    fun `ProduceResponse v9 writes flexible encoding with tagged fields`() {
        val version: Short = 9
        val response = ProduceResponse(
            responses = listOf(
                ProduceResponse.TopicProduceResponse(
                    name = "flex-topic",
                    partitionResponses = listOf(
                        ProduceResponse.PartitionProduceResponse(
                            index = 0,
                            errorCode = 0,
                            baseOffset = 0L,
                            logAppendTimeMs = -1L,
                            logStartOffset = 0L
                        )
                    )
                )
            ),
            throttleTimeMs = 0
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(1, r.readCompactArrayLength())   // 1 topic
        assertEquals("flex-topic", r.readCompactString())
        assertEquals(1, r.readCompactArrayLength())   // 1 partition
        assertEquals(0, r.readInt32())                // index
        assertEquals(0.toShort(), r.readInt16())      // errorCode
        assertEquals(0L, r.readInt64())               // baseOffset
        assertEquals(-1L, r.readInt64())              // logAppendTimeMs
        assertEquals(0L, r.readInt64())               // logStartOffset (v5+)
        assertEquals(0, r.readCompactArrayLength())   // RecordErrors (v8+, empty)
        assertNull(r.readCompactNullableString())     // ErrorMessage (v8+, null)
        r.skipTaggedFields()                           // partition tagged fields
        r.skipTaggedFields()                           // topic tagged fields
        assertEquals(0, r.readInt32())                // throttleTimeMs
        r.skipTaggedFields()                           // message tagged fields
        assertEquals(0, buf.readableBytes())
    }

    // ── FetchResponse ────────────────────────────────────────────────────────

    @Test
    fun `FetchResponse v4 writes throttleTime errorCode sessionId and partition data`() {
        val version: Short = 4
        val response = FetchResponse(
            throttleTimeMs = 0,
            errorCode = 0,
            sessionId = 0,
            responses = listOf(
                FetchResponse.FetchTopicResponse(
                    name = "fetch-topic",
                    partitions = listOf(
                        FetchResponse.FetchPartitionResponse(
                            partitionIndex = 0,
                            errorCode = 0,
                            highWatermark = 10L,
                            lastStableOffset = 10L,
                            abortedTransactions = emptyList(),
                            records = null
                        )
                    )
                )
            )
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(0, r.readInt32())               // throttleTimeMs (v1+)
        // v7+: errorCode + sessionId — NOT present in v4
        assertEquals(1, r.readInt32())               // topic array count (legacy)
        assertEquals("fetch-topic", r.readString())
        assertEquals(1, r.readInt32())               // partition count
        assertEquals(0, r.readInt32())               // partitionIndex
        assertEquals(0.toShort(), r.readInt16())     // errorCode
        assertEquals(10L, r.readInt64())             // highWatermark
        assertEquals(10L, r.readInt64())             // lastStableOffset (v4+)
        // logStartOffset: v5+ only — not present in v4
        assertEquals(0, r.readInt32())               // abortedTransactions count (v4+)
        // records: null → int32 -1 (legacy)
        assertEquals(-1, r.readInt32())
        assertEquals(0, buf.readableBytes())
    }

    // ── FindCoordinatorResponse ──────────────────────────────────────────────

    @Test
    fun `FindCoordinatorResponse v1 writes throttleTime errorCode errorMessage nodeId host port`() {
        val version: Short = 1
        val response = FindCoordinatorResponse(
            throttleTimeMs = 0,
            errorCode = 0,
            errorMessage = null,
            nodeId = 0,
            host = "localhost",
            port = 9092
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(0, r.readInt32())               // throttleTimeMs (v1+)
        assertEquals(0.toShort(), r.readInt16())     // errorCode
        assertNull(r.readString())                   // errorMessage (v1+, nullable)
        assertEquals(0, r.readInt32())               // nodeId
        assertEquals("localhost", r.readString())
        assertEquals(9092, r.readInt32())
        assertEquals(0, buf.readableBytes())
    }

    @Test
    fun `FindCoordinatorResponse v4 writes coordinators array`() {
        val version: Short = 4
        val response = FindCoordinatorResponse(
            throttleTimeMs = 0,
            errorCode = 0,
            errorMessage = null,
            nodeId = 0,
            host = "localhost",
            port = 9092,
            coordinatorKey = "my-group"
        )
        val buf = Unpooled.buffer()
        response.writeTo(KafkaWritable(buf), version)

        val r = KafkaReadable(buf)
        assertEquals(0, r.readInt32())               // throttleTimeMs
        assertEquals(1, r.readCompactArrayLength())  // 1 coordinator
        assertEquals("my-group", r.readCompactString())
        assertEquals(0, r.readInt32())               // nodeId
        assertEquals("localhost", r.readCompactString())
        assertEquals(9092, r.readInt32())
        assertEquals(0.toShort(), r.readInt16())     // errorCode
        assertNull(r.readCompactNullableString())    // errorMessage
        r.skipTaggedFields()                          // coordinator tagged fields
        r.skipTaggedFields()                          // message tagged fields
        assertEquals(0, buf.readableBytes())
    }
}

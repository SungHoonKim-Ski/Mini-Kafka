package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.FetchRequest
import com.minikafka.protocol.message.FetchResponse
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import com.minikafka.storage.LogManager
import com.minikafka.storage.TopicPartition
import io.netty.buffer.Unpooled
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Handles Fetch requests with long-polling (purgatory pattern).
 *
 * If data is immediately available at the requested offsets, the response is sent right away.
 * Otherwise, the handler schedules a delayed completion up to [FetchRequest.maxWaitMs],
 * returning whatever data is available when the timer fires. This avoids busy-polling
 * by consumers and reduces broker CPU usage during low-throughput periods.
 */
class FetchHandler(
    private val logManager: LogManager
) : AsyncRequestHandler {

    override val apiKey: ApiKey = ApiKey.FETCH

    private val scheduler = Executors.newSingleThreadScheduledExecutor { r ->
        Thread(r, "fetch-timeout-scheduler").also { it.isDaemon = true }
    }

    override fun handleAsync(request: KafkaRequest, ctx: RequestContext): CompletableFuture<KafkaResponse> {
        val header = request.header
        val version = header.apiVersion
        val responseHeaderVersion = ApiKey.FETCH.responseHeaderVersion(version)

        val readable = KafkaReadable(request.body)
        val fetchRequest = FetchRequest.readFrom(readable, version)

        val future = CompletableFuture<KafkaResponse>()

        fun buildKafkaResponse(): KafkaResponse {
            val topicResponses = fetchRequest.topics.map { fetchTopic ->
                val partitionResponses = fetchTopic.partitions.map { fetchPartition ->
                    val tp = TopicPartition(fetchTopic.name, fetchPartition.partition)
                    val log = logManager.getLog(tp)

                    if (log == null) {
                        FetchResponse.FetchPartitionResponse(
                            partitionIndex = fetchPartition.partition,
                            errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                            highWatermark = -1L,
                            lastStableOffset = -1L,
                            logStartOffset = -1L,
                            records = null
                        )
                    } else {
                        val leo = log.logEndOffset()
                        val fetchData = log.read(fetchPartition.fetchOffset, fetchPartition.partitionMaxBytes)
                        val recordsBuf = if (fetchData != null) {
                            Unpooled.wrappedBuffer(fetchData.records)
                        } else {
                            null
                        }
                        FetchResponse.FetchPartitionResponse(
                            partitionIndex = fetchPartition.partition,
                            errorCode = ErrorCode.NONE.code,
                            highWatermark = leo,
                            lastStableOffset = leo,
                            logStartOffset = log.logStartOffset(),
                            records = recordsBuf
                        )
                    }
                }
                FetchResponse.FetchTopicResponse(name = fetchTopic.name, partitions = partitionResponses)
            }

            val response = FetchResponse(responses = topicResponses)
            return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
                response.writeTo(writable, version)
            }
        }

        val hasData = fetchRequest.topics.any { fetchTopic ->
            fetchTopic.partitions.any { fetchPartition ->
                val tp = TopicPartition(fetchTopic.name, fetchPartition.partition)
                val log = logManager.getLog(tp)
                log != null && fetchPartition.fetchOffset < log.logEndOffset()
            }
        }

        if (hasData || fetchRequest.maxWaitMs <= 0) {
            future.complete(buildKafkaResponse())
        } else {
            // Long-poll: wait up to maxWaitMs then return whatever is available
            scheduler.schedule({
                future.complete(buildKafkaResponse())
            }, fetchRequest.maxWaitMs.toLong(), TimeUnit.MILLISECONDS)
        }

        return future
    }
}

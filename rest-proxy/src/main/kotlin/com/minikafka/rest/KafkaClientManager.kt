package com.minikafka.rest

import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
// OffsetSpec removed — using Consumer.beginningOffsets/endOffsets instead
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.Properties
import java.util.UUID

/**
 * Kafka 클라이언트 매니저.
 *
 * REST API 엔드포인트에서 사용하는 Kafka 클라이언트(AdminClient, Producer, Consumer)를
 * 하나의 클래스로 래핑합니다. AdminClient와 Producer는 lazy 초기화되어 재사용되며,
 * Consumer는 [consume] 호출마다 새로 생성됩니다.
 *
 * **스레드 안전성**: [producer]와 [adminClient]는 Kafka 클라이언트 라이브러리 자체가
 * 스레드 안전하므로 여러 Ktor 코루틴에서 동시에 호출해도 안전합니다.
 * [consume]은 매 호출마다 새 KafkaConsumer를 생성하므로 동시성 문제가 없습니다.
 *
 * @param brokerAddress Kafka 브로커 주소 (예: "localhost:9092")
 */
class KafkaClientManager(private val brokerAddress: String) {

    private val logger = LoggerFactory.getLogger(KafkaClientManager::class.java)

    /** String key/value 직렬화를 사용하는 공유 Producer. acks=1, retries=0, linger.ms=0. */
    private val producer: KafkaProducer<String, String> by lazy {
        val props = Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerAddress)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.ACKS_CONFIG, "1")
            put(ProducerConfig.RETRIES_CONFIG, 0)
            put(ProducerConfig.LINGER_MS_CONFIG, 0)
        }
        KafkaProducer(props)
    }

    /** 토픽 관리에 사용하는 공유 AdminClient. 요청 타임아웃 5초, API 타임아웃 10초. */
    private val adminClient: AdminClient by lazy {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokerAddress)
            put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000)
            put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10000)
        }
        AdminClient.create(props)
    }

    /**
     * 브로커에 존재하는 모든 토픽 이름을 조회합니다.
     *
     * 내부적으로 [AdminClient.listTopics]를 호출합니다.
     *
     * @return 토픽 이름의 Set
     */
    fun listTopics(): Set<String> {
        return adminClient.listTopics().names().get()
    }

    /**
     * 새 토픽을 생성합니다.
     *
     * 내부적으로 [AdminClient.createTopics]를 호출합니다. Replication factor는 1로 고정됩니다.
     * 생성 후 [describeTopic]을 호출하여 상세 정보를 반환합니다.
     *
     * @param name 생성할 토픽 이름
     * @param partitions 파티션 수
     * @return 생성된 토픽의 상세 정보
     * @throws org.apache.kafka.common.errors.TopicExistsException 이미 존재하는 토픽
     */
    fun createTopic(name: String, partitions: Int): TopicInfo {
        val newTopic = NewTopic(name, partitions, 1.toShort())
        adminClient.createTopics(listOf(newTopic)).all().get()
        return describeTopic(name)
    }

    /**
     * 토픽의 상세 정보를 조회합니다.
     *
     * 내부적으로 [AdminClient.describeTopics]로 파티션/리더 정보를 가져오고,
     * [AdminClient.listOffsets]로 각 파티션의 earliest/latest 오프셋을 조회합니다.
     *
     * @param name 조회할 토픽 이름
     * @return 토픽 상세 정보 (파티션별 리더, 오프셋 포함)
     * @throws TopicNotFoundException 토픽이 존재하지 않을 때
     */
    fun describeTopic(name: String): TopicInfo {
        val description = adminClient.describeTopics(listOf(name)).allTopicNames().get()[name]
            ?: throw TopicNotFoundException(name)

        // AdminClient.listOffsets가 타임아웃될 수 있으므로, Consumer를 사용하여 오프셋 조회
        val partitions = description.partitions().map { TopicPartition(name, it.partition()) }

        val partitionDetails = try {
            val consumer = createTempConsumer()
            consumer.use { c ->
                c.assign(partitions)
                val beginningOffsets = c.beginningOffsets(partitions)
                val endOffsets = c.endOffsets(partitions)

                description.partitions().map { partitionInfo ->
                    val tp = TopicPartition(name, partitionInfo.partition())
                    PartitionDetail(
                        partition = partitionInfo.partition(),
                        leader = partitionInfo.leader().id(),
                        startOffset = beginningOffsets[tp] ?: 0,
                        endOffset = endOffsets[tp] ?: 0
                    )
                }
            }
        } catch (e: Exception) {
            // 오프셋 조회 실패 시 0으로 폴백
            logger.warn("Failed to get offsets for topic '{}', using defaults", name, e)
            description.partitions().map { partitionInfo ->
                PartitionDetail(
                    partition = partitionInfo.partition(),
                    leader = partitionInfo.leader().id(),
                    startOffset = 0,
                    endOffset = 0
                )
            }
        }

        return TopicInfo(
            name = name,
            partitions = description.partitions().size,
            partitionDetails = partitionDetails
        )
    }

    private fun createTempConsumer(): KafkaConsumer<String, String> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerAddress)
            put(ConsumerConfig.GROUP_ID_CONFIG, "rest-proxy-describe-${UUID.randomUUID()}")
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
            put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000")
            put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000")
            put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000")
            put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "5000")
        }
        return KafkaConsumer(props)
    }

    /**
     * 토픽을 삭제합니다.
     *
     * 내부적으로 [AdminClient.deleteTopics]를 호출합니다. 삭제된 데이터는 복구할 수 없습니다.
     *
     * @param name 삭제할 토픽 이름
     */
    fun deleteTopic(name: String) {
        adminClient.deleteTopics(listOf(name)).all().get()
    }

    /**
     * 토픽에 메시지를 전송합니다 (Produce).
     *
     * 내부적으로 공유 [KafkaProducer.send]를 사용하며, acks=1 설정으로
     * 리더 파티션 기록 확인 후 메타데이터를 반환합니다. 동기 전송(send().get())을 사용합니다.
     *
     * @param topic 대상 토픽 이름
     * @param key 메시지 키 (null이면 라운드로빈 배분)
     * @param value 메시지 값
     * @param partition 대상 파티션 (null이면 키 해시 또는 라운드로빈으로 결정)
     * @return 전송 결과 (토픽, 파티션, 오프셋, 타임스탬프)
     */
    fun produce(topic: String, key: String?, value: String, partition: Int? = null): ProduceResult {
        val record = if (partition != null) {
            ProducerRecord(topic, partition, key, value)
        } else {
            ProducerRecord(topic, key, value)
        }
        val metadata = producer.send(record).get()
        return ProduceResult(
            topic = metadata.topic(),
            partition = metadata.partition(),
            offset = metadata.offset(),
            timestamp = metadata.timestamp()
        )
    }

    /**
     * 토픽에서 메시지를 읽습니다 (Consume).
     *
     * 컨슈머 그룹 기반 구독 대신 assign+seek 방식으로 직접 파티션을 지정합니다.
     * 매 호출마다 임의의 group.id를 가진 새 [KafkaConsumer]를 생성하고, 응답 후 즉시 닫습니다.
     * auto.offset.reset=earliest, enable.auto.commit=false로 설정됩니다.
     *
     * @param topic 읽을 토픽 이름
     * @param partition 읽을 파티션 번호 (null이면 모든 파티션)
     * @param offset 시작 오프셋 (null이면 파티션 처음부터)
     * @param maxMessages 최대 반환 메시지 수
     * @param timeoutMs 최대 대기 시간 (밀리초). 이 시간 내에 메시지가 없으면 빈 결과 반환
     * @return 소비된 메시지 레코드 목록
     * @throws TopicNotFoundException 토픽이 존재하지 않을 때
     */
    fun consume(
        topic: String,
        partition: Int?,
        offset: Long?,
        maxMessages: Int,
        timeoutMs: Long
    ): List<ConsumeRecord> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerAddress)
            put(ConsumerConfig.GROUP_ID_CONFIG, "rest-proxy-${UUID.randomUUID()}")
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
            put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "1000")
            put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000")
            put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000")
        }

        val consumer = KafkaConsumer<String, String>(props)
        return try {
            // 토픽 정보를 조회하여 파티션 목록을 얻음
            val description = adminClient.describeTopics(listOf(topic)).allTopicNames().get()[topic]
                ?: throw TopicNotFoundException(topic)

            val partitions = if (partition != null) {
                listOf(TopicPartition(topic, partition))
            } else {
                description.partitions().map { TopicPartition(topic, it.partition()) }
            }

            consumer.assign(partitions)

            if (offset != null) {
                partitions.forEach { consumer.seek(it, offset) }
            } else {
                consumer.seekToBeginning(partitions)
            }

            val records = mutableListOf<ConsumeRecord>()
            val deadline = System.currentTimeMillis() + timeoutMs

            while (records.size < maxMessages && System.currentTimeMillis() < deadline) {
                val remaining = deadline - System.currentTimeMillis()
                if (remaining <= 0) break

                val polled = consumer.poll(Duration.ofMillis(minOf(remaining, 1000)))
                for (record in polled) {
                    if (records.size >= maxMessages) break
                    records.add(
                        ConsumeRecord(
                            topic = record.topic(),
                            partition = record.partition(),
                            offset = record.offset(),
                            key = record.key(),
                            value = record.value(),
                            timestamp = record.timestamp()
                        )
                    )
                }
            }

            records
        } finally {
            consumer.close(Duration.ofMillis(1000))
        }
    }

    /**
     * 모든 Kafka 클라이언트 리소스를 정리합니다.
     *
     * Producer와 AdminClient를 각각 5초 타임아웃으로 닫습니다.
     * 개별 클라이언트 닫기 실패 시 경고 로그를 남기고 나머지를 계속 닫습니다.
     */
    fun close() {
        try {
            producer.close(Duration.ofMillis(5000))
        } catch (e: Exception) {
            logger.warn("Error closing producer", e)
        }
        try {
            adminClient.close(Duration.ofMillis(5000))
        } catch (e: Exception) {
            logger.warn("Error closing admin client", e)
        }
    }
}

/**
 * 토픽을 찾을 수 없을 때 발생하는 예외.
 *
 * StatusPages 플러그인에서 이 예외를 404 Not Found로 변환합니다.
 *
 * @property topic 찾을 수 없는 토픽 이름
 */
class TopicNotFoundException(val topic: String) : RuntimeException("Topic '$topic' not found")

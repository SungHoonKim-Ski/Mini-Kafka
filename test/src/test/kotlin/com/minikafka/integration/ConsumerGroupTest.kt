package com.minikafka.integration

import com.minikafka.server.BrokerConfig
import com.minikafka.server.BrokerServer
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import java.io.File
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(120, unit = TimeUnit.SECONDS)
class ConsumerGroupTest {

    private lateinit var server: BrokerServer
    private val port = 19093
    private val dataDir = "/tmp/mini-kafka-cg-test-${System.currentTimeMillis()}"

    @BeforeAll
    fun setup() {
        val config = BrokerConfig(
            port = port,
            dataDir = dataDir,
            numPartitions = 3,
            groupInitialRebalanceDelayMs = 2000  // must exceed heartbeatIntervalMs (1000ms) so existing members can re-join before trigger fires
        )
        server = BrokerServer(config)
        server.start()
        Thread.sleep(1500)
    }

    @AfterAll
    fun teardown() {
        server.shutdown()
        File(dataDir).deleteRecursively()
    }

    private fun createAdminClient(): AdminClient {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:$port")
            put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
            put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000")
        }
        return AdminClient.create(props)
    }

    private fun createProducer(): KafkaProducer<String, String> {
        val props = Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:$port")
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.ACKS_CONFIG, "1")
            put(ProducerConfig.RETRIES_CONFIG, 0)
            put(ProducerConfig.LINGER_MS_CONFIG, 0)
        }
        return KafkaProducer(props)
    }

    private fun createConsumer(groupId: String): KafkaConsumer<String, String> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:$port")
            put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
            put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "500")
            put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000")
            put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000")
            put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "30000")
        }
        return KafkaConsumer(props)
    }

    // ── helpers ───────────────────────────────────────────────────────────────

    private fun createTopicWithPartitions(name: String, partitions: Int) {
        createAdminClient().use { admin ->
            admin.createTopics(listOf(NewTopic(name, partitions, 1))).all().get(15, TimeUnit.SECONDS)
        }
    }

    // ── tests ─────────────────────────────────────────────────────────────────

    @Test
    fun `single consumer in group receives all partitions`() {
        val topic = "cg-single-${System.currentTimeMillis()}"
        createTopicWithPartitions(topic, 3)

        // Produce messages to all 3 partitions
        createProducer().use { producer ->
            for (p in 0..2) {
                producer.send(ProducerRecord(topic, p, "key-$p", "value-$p")).get()
            }
        }

        createConsumer("group-single-${System.currentTimeMillis()}").use { consumer ->
            consumer.subscribe(listOf(topic))

            val received = mutableListOf<String>()
            val deadline = System.currentTimeMillis() + 30_000

            while (received.size < 3 && System.currentTimeMillis() < deadline) {
                val records = consumer.poll(Duration.ofMillis(500))
                for (rec in records) received.add(rec.value())
            }

            assertEquals(3, received.size, "Single consumer should receive all 3 messages from 3 partitions")
        }
    }

    @Test
    fun `two consumers in same group both get assigned partitions after rebalance`() {
        val topic = "cg-rebalance-${System.currentTimeMillis()}"
        val groupId = "rebalance-group-${System.currentTimeMillis()}"
        createTopicWithPartitions(topic, 3)

        // Produce 30 messages spread across partitions
        createProducer().use { producer ->
            for (i in 0 until 30) {
                producer.send(ProducerRecord(topic, i % 3, "key-$i", "value-$i")).get()
            }
        }

        val consumer1 = createConsumer(groupId)
        val consumer2 = createConsumer(groupId)
        // Use a set to deduplicate — rebalance can cause re-delivery of uncommitted offsets
        val receivedValues = mutableSetOf<String>()

        try {
            consumer1.subscribe(listOf(topic))
            // First poll triggers join group for consumer1 → gets all 3 partitions
            consumer1.poll(Duration.ofMillis(3000))

            consumer2.subscribe(listOf(topic))
            // First poll triggers join group for consumer2 → rebalance starts
            consumer2.poll(Duration.ofMillis(3000))

            // Allow rebalance to complete by polling both consumers.
            // We use a Set to track unique values — rebalance can cause re-delivery of
            // uncommitted records, so exact count may exceed 30 but unique values must equal 30.
            val deadline = System.currentTimeMillis() + 45_000
            while (receivedValues.size < 30 && System.currentTimeMillis() < deadline) {
                for (rec in consumer1.poll(Duration.ofMillis(500))) receivedValues.add(rec.value())
                for (rec in consumer2.poll(Duration.ofMillis(500))) receivedValues.add(rec.value())
            }

            assertEquals(30, receivedValues.size, "Both consumers together should receive all 30 unique messages, got: $receivedValues")
        } finally {
            consumer1.close()
            consumer2.close()
        }
    }

    @Test
    fun `consumer group rebalance assigns partitions to second consumer`() {
        val topic = "cg-assign-${System.currentTimeMillis()}"
        val groupId = "assign-group-${System.currentTimeMillis()}"
        createTopicWithPartitions(topic, 3)

        val consumer1 = createConsumer(groupId)
        val consumer2 = createConsumer(groupId)

        try {
            // Consumer1 joins first and gets all partitions
            consumer1.subscribe(listOf(topic))
            val deadline1 = System.currentTimeMillis() + 15_000
            while (consumer1.assignment().size < 3 && System.currentTimeMillis() < deadline1) {
                consumer1.poll(Duration.ofMillis(500))
            }
            assertEquals(3, consumer1.assignment().size,
                "Consumer1 should initially own all 3 partitions, got ${consumer1.assignment()}")

            // Consumer2 joins → triggers rebalance
            consumer2.subscribe(listOf(topic))

            // Poll both consumers in a loop until the rebalance stabilises.
            // Stable = both have non-empty assignments and their assignments don't overlap.
            val deadline2 = System.currentTimeMillis() + 30_000
            var partitions1 = emptySet<org.apache.kafka.common.TopicPartition>()
            var partitions2 = emptySet<org.apache.kafka.common.TopicPartition>()
            while (System.currentTimeMillis() < deadline2) {
                consumer2.poll(Duration.ofMillis(500))
                consumer1.poll(Duration.ofMillis(500))
                partitions1 = consumer1.assignment()
                partitions2 = consumer2.assignment()
                val total = partitions1.size + partitions2.size
                val overlap = partitions1.intersect(partitions2)
                if (total == 3 && overlap.isEmpty()) break
            }

            val totalPartitions = partitions1.size + partitions2.size
            assertEquals(3, totalPartitions,
                "After rebalance: consumer1 has $partitions1, consumer2 has $partitions2")

            val overlap = partitions1.intersect(partitions2)
            assertTrue(overlap.isEmpty(), "No partition should be assigned to both consumers: $overlap")
        } finally {
            consumer1.close()
            consumer2.close()
        }
    }

    @Test
    fun `produce and consume with explicit partition assignment`() {
        val topic = "cg-explicit-${System.currentTimeMillis()}"
        createTopicWithPartitions(topic, 3)

        // Produce 5 messages to partition 0
        createProducer().use { producer ->
            for (i in 0 until 5) {
                producer.send(ProducerRecord(topic, 0, "key-$i", "value-$i")).get()
            }
        }

        createConsumer("group-explicit-${System.currentTimeMillis()}").use { consumer ->
            consumer.subscribe(listOf(topic))
            val received = mutableListOf<String>()
            val deadline = System.currentTimeMillis() + 30_000

            while (received.size < 5 && System.currentTimeMillis() < deadline) {
                for (rec in consumer.poll(Duration.ofMillis(500))) received.add(rec.value())
            }

            assertEquals(5, received.size, "Should receive all 5 messages from partition 0")
        }
    }
}

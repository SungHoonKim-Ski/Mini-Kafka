package com.minikafka.integration

import com.minikafka.server.BrokerConfig
import com.minikafka.server.BrokerServer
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
import java.io.File
import java.time.Duration
import java.util.Properties
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ProduceConsumeTest {

    private lateinit var server: BrokerServer
    private val port = 19092
    private val dataDir = "/tmp/mini-kafka-test-${System.currentTimeMillis()}"

    @BeforeAll
    fun setup() {
        val config = BrokerConfig(port = port, dataDir = dataDir)
        server = BrokerServer(config)
        server.start()
        Thread.sleep(1000) // Wait for server to be ready
    }

    @AfterAll
    fun teardown() {
        server.shutdown()
        File(dataDir).deleteRecursively()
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
            put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "1000")
            put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000")
            put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000")
        }
        return KafkaConsumer(props)
    }

    @Test
    fun `produce and consume messages`() {
        val topic = "test-topic-${System.currentTimeMillis()}"
        val messageCount = 10

        // Produce
        createProducer().use { producer ->
            for (i in 0 until messageCount) {
                val record = ProducerRecord(topic, "key-$i", "value-$i")
                producer.send(record).get()
            }
        }

        // Consume
        createConsumer("test-group-1").use { consumer ->
            consumer.subscribe(listOf(topic))

            val received = mutableListOf<String>()
            val deadline = System.currentTimeMillis() + 30_000

            while (received.size < messageCount && System.currentTimeMillis() < deadline) {
                val records = consumer.poll(Duration.ofMillis(1000))
                for (record in records) {
                    received.add(record.value())
                }
            }

            assertEquals(messageCount, received.size, "Should receive all $messageCount messages")
            for (i in 0 until messageCount) {
                assertEquals("value-$i", received[i])
            }
        }
    }

    @Test
    fun `produce to specific partition`() {
        val topic = "partition-test-${System.currentTimeMillis()}"

        createProducer().use { producer ->
            val record = ProducerRecord(topic, 0, "key", "hello-partition-0")
            val metadata = producer.send(record).get()
            assertEquals(0, metadata.partition())
            assertTrue(metadata.offset() >= 0)
        }
    }
}

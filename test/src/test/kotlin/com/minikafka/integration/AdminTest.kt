package com.minikafka.integration

import com.minikafka.server.BrokerConfig
import com.minikafka.server.BrokerServer
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.errors.TopicExistsException
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import java.io.File
import java.util.Properties
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(60, unit = TimeUnit.SECONDS)
class AdminTest {

    private lateinit var server: BrokerServer
    private val port = 19094
    private val dataDir = "/tmp/mini-kafka-admin-test-${System.currentTimeMillis()}"

    @BeforeAll
    fun setup() {
        val config = BrokerConfig(port = port, dataDir = dataDir, autoCreateTopicsEnable = true)
        server = BrokerServer(config)
        server.start()
        Thread.sleep(1000)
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
        }
        return KafkaProducer(props)
    }

    @Test
    fun `CreateTopics succeeds for new topic`() {
        val topicName = "admin-create-${System.currentTimeMillis()}"
        createAdminClient().use { admin ->
            val result = admin.createTopics(listOf(NewTopic(topicName, 1, 1)))
            result.all().get(15, TimeUnit.SECONDS)

            // Verify by listing topics / fetching metadata
            val topics = admin.listTopics().names().get(10, TimeUnit.SECONDS)
            assertTrue(topics.contains(topicName), "Expected $topicName in topic list, got: $topics")
        }
    }

    @Test
    fun `CreateTopics for existing topic returns TOPIC_ALREADY_EXISTS error`() {
        val topicName = "admin-dup-${System.currentTimeMillis()}"
        createAdminClient().use { admin ->
            // First creation should succeed
            admin.createTopics(listOf(NewTopic(topicName, 1, 1))).all().get(15, TimeUnit.SECONDS)

            // Second creation should fail with TopicExistsException
            var caughtException: Exception? = null
            try {
                admin.createTopics(listOf(NewTopic(topicName, 1, 1))).all().get(15, TimeUnit.SECONDS)
            } catch (e: ExecutionException) {
                caughtException = e.cause as? Exception
            }
            assertNotNull(caughtException, "Expected an exception for duplicate topic creation")
            assertTrue(
                caughtException is TopicExistsException,
                "Expected TopicExistsException but got ${caughtException?.javaClass?.simpleName}"
            )
        }
    }

    @Test
    fun `DeleteTopics succeeds for existing topic`() {
        val topicName = "admin-delete-${System.currentTimeMillis()}"
        createAdminClient().use { admin ->
            // Create then delete
            admin.createTopics(listOf(NewTopic(topicName, 1, 1))).all().get(15, TimeUnit.SECONDS)
            admin.deleteTopics(listOf(topicName)).all().get(15, TimeUnit.SECONDS)

            // Verify topic is gone
            val topics = admin.listTopics().names().get(10, TimeUnit.SECONDS)
            assertTrue(!topics.contains(topicName), "Expected $topicName to be deleted, but it still appears in: $topics")
        }
    }

    @Test
    fun `metadata request for non-existent topic with auto-create enabled creates the topic`() {
        val topicName = "auto-create-${System.currentTimeMillis()}"

        // Sending a produce record to a non-existent topic triggers auto-create via metadata
        createProducer().use { producer ->
            val record = ProducerRecord(topicName, "key", "value")
            val meta = producer.send(record).get(15, TimeUnit.SECONDS)
            assertEquals(0, meta.partition())
            assertTrue(meta.offset() >= 0)
        }

        // Topic should now exist
        createAdminClient().use { admin ->
            val topics = admin.listTopics().names().get(10, TimeUnit.SECONDS)
            assertTrue(topics.contains(topicName), "Expected auto-created topic $topicName in: $topics")
        }
    }
}

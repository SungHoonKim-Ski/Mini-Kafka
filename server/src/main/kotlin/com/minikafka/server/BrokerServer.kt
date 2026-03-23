package com.minikafka.server

import com.minikafka.server.coordinator.GroupCoordinator
import com.minikafka.server.handler.*
import com.minikafka.server.network.KafkaServerBootstrap
import com.minikafka.server.topic.TopicManager
import com.minikafka.storage.LogManager
import org.slf4j.LoggerFactory

class BrokerServer(private val config: BrokerConfig = BrokerConfig()) {

    private val logger = LoggerFactory.getLogger(BrokerServer::class.java)

    private val topicManager = TopicManager()
    private val logManager = LogManager(config.dataDir)
    private val groupCoordinator = GroupCoordinator(config)
    private val requestRouter = RequestRouter()
    private val bootstrap = KafkaServerBootstrap(config, requestRouter)

    init {
        registerHandlers()
    }

    private fun registerHandlers() {
        // Core
        requestRouter.register(ApiVersionsHandler())
        requestRouter.register(MetadataHandler(config, topicManager))

        // Data path
        requestRouter.register(ProduceHandler(config, topicManager, logManager))
        requestRouter.register(FetchHandler(logManager))
        requestRouter.register(ListOffsetsHandler(logManager))

        // Consumer group
        requestRouter.register(FindCoordinatorHandler(config))
        requestRouter.register(JoinGroupHandler(groupCoordinator))
        requestRouter.register(SyncGroupHandler(groupCoordinator))
        requestRouter.register(HeartbeatHandler(groupCoordinator))
        requestRouter.register(LeaveGroupHandler(groupCoordinator))
        requestRouter.register(OffsetCommitHandler(groupCoordinator))
        requestRouter.register(OffsetFetchHandler(groupCoordinator))

        // Admin
        requestRouter.register(CreateTopicsHandler(topicManager))
        requestRouter.register(DeleteTopicsHandler(topicManager))
    }

    fun start() {
        logger.info("Starting BrokerServer nodeId={} on {}:{}", config.nodeId, config.host, config.port)
        bootstrap.start()
    }

    fun shutdown() {
        logger.info("Shutting down BrokerServer")
        groupCoordinator.shutdown()
        bootstrap.shutdown()
    }
}

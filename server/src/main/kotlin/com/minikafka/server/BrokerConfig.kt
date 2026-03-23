package com.minikafka.server

data class BrokerConfig(
    val nodeId: Int = 0,
    val host: String = "localhost",
    val port: Int = 9092,
    val dataDir: String = "/tmp/mini-kafka-logs",
    val numPartitions: Int = 1,
    val defaultReplicationFactor: Short = 1,
    val logSegmentBytes: Int = 1_073_741_824,
    val autoCreateTopicsEnable: Boolean = true,
    val groupMinSessionTimeoutMs: Int = 6000,
    val groupMaxSessionTimeoutMs: Int = 1_800_000,
    val groupInitialRebalanceDelayMs: Int = 3000,
    val offsetsRetentionMs: Long = 7_200_000
)

package com.minikafka.server.topic

import java.util.concurrent.ConcurrentHashMap

data class PartitionInfo(
    val index: Int,
    val leaderId: Int = 0,
    val leaderEpoch: Int = 0
)

data class TopicInfo(
    val name: String,
    val numPartitions: Int,
    val partitions: Map<Int, PartitionInfo>,
    val isInternal: Boolean = false
)

class TopicManager {

    private val topics = ConcurrentHashMap<String, TopicInfo>()

    fun getOrCreateTopic(name: String, numPartitions: Int): TopicInfo {
        return topics.computeIfAbsent(name) { createTopicInfo(name, numPartitions) }
    }

    fun getTopic(name: String): TopicInfo? = topics[name]

    fun deleteTopic(name: String): Boolean = topics.remove(name) != null

    fun allTopics(): Map<String, TopicInfo> = HashMap(topics)

    private fun createTopicInfo(name: String, numPartitions: Int): TopicInfo {
        val partitions = (0 until numPartitions).associate { idx ->
            idx to PartitionInfo(index = idx, leaderId = 0, leaderEpoch = 0)
        }
        return TopicInfo(name = name, numPartitions = numPartitions, partitions = partitions)
    }
}

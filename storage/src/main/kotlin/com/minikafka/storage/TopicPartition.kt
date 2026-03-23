package com.minikafka.storage

data class TopicPartition(val topic: String, val partition: Int) {
    val dirName: String get() = "$topic-$partition"
}

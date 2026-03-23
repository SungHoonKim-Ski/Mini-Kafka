package com.minikafka.storage

data class LogConfig(
    val segmentBytes: Int = 1_073_741_824,  // 1 GB
    val indexIntervalBytes: Int = 4096,
    val maxIndexSize: Int = 10 * 1024 * 1024  // 10 MB
)

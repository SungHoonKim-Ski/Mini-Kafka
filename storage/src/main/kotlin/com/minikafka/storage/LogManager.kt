package com.minikafka.storage

import java.io.File
import java.util.concurrent.ConcurrentHashMap

/**
 * Manages all topic-partition [Log] instances for the broker.
 *
 * Thread-safe: uses [ConcurrentHashMap] with compute-if-absent semantics.
 */
class LogManager(
    dataDir: String,
    private val config: LogConfig = LogConfig()
) {
    private val rootDir = File(dataDir).also { it.mkdirs() }
    private val logs = ConcurrentHashMap<TopicPartition, Log>()

    /**
     * Return the existing [Log] for this partition, or create and open one.
     */
    fun getOrCreateLog(tp: TopicPartition): Log =
        logs.computeIfAbsent(tp) {
            val dir = File(rootDir, tp.dirName)
            Log(dir, config)
        }

    /**
     * Return the [Log] for this partition if it already exists, or null.
     */
    fun getLog(tp: TopicPartition): Log? = logs[tp]

    /**
     * Close and remove the log for the given partition.
     * The on-disk data is NOT deleted — callers that want to purge must do so
     * separately after this call.
     */
    fun deleteLog(tp: TopicPartition) {
        val log = logs.remove(tp)
        log?.close()
    }

    /** Close all managed logs cleanly. */
    fun close() {
        logs.values.forEach { it.close() }
        logs.clear()
    }
}

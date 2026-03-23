package com.minikafka.storage

import java.io.File
import java.io.RandomAccessFile
import java.nio.MappedByteBuffer
import java.nio.channels.FileChannel

data class TimestampOffset(val timestamp: Long, val offset: Long)

/**
 * Sparse timestamp-to-offset index.
 *
 * File format: repeated entries of
 *   timestamp      : int64
 *   relativeOffset : int32  (offset - baseOffset)
 * = 12 bytes per entry.
 */
class TimeIndex(
    private val file: File,
    private val baseOffset: Long,
    maxIndexSize: Int
) {
    private val ENTRY_SIZE = 12

    private val raf = RandomAccessFile(file, "rw")
    private var mmap: MappedByteBuffer

    private var entries: Int = 0
    private val maxEntries: Int = maxIndexSize / ENTRY_SIZE
    private var lastTimestamp: Long = Long.MIN_VALUE

    init {
        raf.setLength(maxIndexSize.toLong())
        mmap = raf.channel.map(FileChannel.MapMode.READ_WRITE, 0, maxIndexSize.toLong())

        // Recover existing entry count
        var idx = 0
        while (idx < maxEntries) {
            val ts = mmap.getLong(idx * ENTRY_SIZE)
            if (ts == 0L && idx > 0) break
            if (ts == 0L && idx == 0) break
            idx++
        }
        entries = idx
        if (entries > 0) {
            lastTimestamp = mmap.getLong((entries - 1) * ENTRY_SIZE)
        }
    }

    /**
     * Append only if timestamp is strictly greater than the last recorded
     * timestamp (to keep the index monotonically increasing).
     */
    fun maybeAppend(timestamp: Long, offset: Long) {
        if (entries >= maxEntries) return
        if (timestamp <= lastTimestamp) return
        val relativeOffset = (offset - baseOffset).toInt()
        val pos = entries * ENTRY_SIZE
        mmap.putLong(pos, timestamp)
        mmap.putInt(pos + 8, relativeOffset)
        entries++
        lastTimestamp = timestamp
    }

    /**
     * Binary search for the largest entry whose timestamp <= targetTimestamp.
     * Returns null if no entry qualifies.
     */
    fun lookup(targetTimestamp: Long): TimestampOffset? {
        if (entries == 0) return null

        var lo = 0
        var hi = entries - 1
        while (lo < hi) {
            val mid = (lo + hi + 1) / 2
            val midTs = mmap.getLong(mid * ENTRY_SIZE)
            if (midTs <= targetTimestamp) lo = mid else hi = mid - 1
        }
        val foundTs = mmap.getLong(lo * ENTRY_SIZE)
        if (foundTs > targetTimestamp) return null
        val foundRel = mmap.getInt(lo * ENTRY_SIZE + 8)
        return TimestampOffset(foundTs, baseOffset + foundRel)
    }

    fun flush() {
        mmap.force()
    }

    fun close() {
        flush()
        raf.channel.truncate((entries * ENTRY_SIZE).toLong())
        raf.close()
    }
}

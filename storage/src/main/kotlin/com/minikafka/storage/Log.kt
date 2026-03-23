package com.minikafka.storage

import java.io.File
import java.util.TreeMap
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

/**
 * Per-partition append-only log composed of one or more [LogSegment]s.
 *
 * The active segment is always the last one in [segments]. When it exceeds
 * [LogConfig.segmentBytes] a new segment is rolled.
 */
class Log(
    private val dir: File,
    private val config: LogConfig
) {
    // TreeMap keyed by segment baseOffset for O(log n) lookups
    private val segments = TreeMap<Long, LogSegment>()
    private val lock = ReentrantReadWriteLock()

    // Next offset to be assigned to an incoming batch
    @Volatile private var nextOffset: Long = 0L

    init {
        dir.mkdirs()
        // Recover existing segments from disk
        val logFiles = dir.listFiles { f -> f.extension == "log" }
            ?.sortedBy { it.nameWithoutExtension.toLong() }
            ?: emptyList()

        for (logFile in logFiles) {
            val segBase = logFile.nameWithoutExtension.toLong()
            val seg = LogSegment(segBase, dir, config)
            segments[segBase] = seg

            // Advance nextOffset past this segment's content
            val segEnd = recoverSegmentEndOffset(seg)
            if (segEnd > nextOffset) nextOffset = segEnd
        }

        if (segments.isEmpty()) {
            // Brand new log — create the first segment
            val seg = LogSegment(0L, dir, config)
            segments[0L] = seg
            nextOffset = 0L
        }
    }

    /** Scan a segment to find the highest offset + 1. */
    private fun recoverSegmentEndOffset(seg: LogSegment): Long {
        val size = seg.sizeInBytes()
        if (size == 0L) return seg.baseOffset

        // Read the last batch header by scanning from the beginning.
        // For recovery we do a full scan; production Kafka uses a checkpoint
        // file, but for mini-kafka a scan is acceptable.
        var pos = 0L
        var lastEnd = seg.baseOffset

        // Use a small buffer to scan batch headers
        val tempBuf = java.nio.ByteBuffer.allocate(RecordBatch.BATCH_HEADER_SIZE)
        val logFile = File(dir, seg.baseOffset.toString().padStart(20, '0') + ".log")
        val raf = java.io.RandomAccessFile(logFile, "r")
        try {
            val fc = raf.channel
            val fileSize = fc.size()
            while (pos < fileSize) {
                tempBuf.clear()
                var read = 0
                while (read < RecordBatch.BATCH_HEADER_SIZE && pos + read < fileSize) {
                    val n = fc.read(tempBuf, pos + read)
                    if (n <= 0) break
                    read += n
                }
                if (read < RecordBatch.BATCH_HEADER_SIZE) break
                val bytes = tempBuf.array()
                val batchLength = RecordBatch.readBatchLength(bytes)
                if (batchLength <= 0) break
                val baseOff = RecordBatch.readBaseOffset(bytes)
                val lastDelta = RecordBatch.readLastOffsetDelta(bytes)
                lastEnd = baseOff + lastDelta + 1
                pos += RecordBatch.totalBatchSize(batchLength)
            }
        } finally {
            raf.close()
        }
        return lastEnd
    }

    private fun activeSegment(): LogSegment = segments.lastEntry().value

    /**
     * Append raw RecordBatch bytes to the log.
     *
     * Assigns the next available base offset to the batch, rewrites the
     * BaseOffset field in the header (safe — CRC covers only bytes 21+),
     * then writes to the active segment. Rolls to a new segment if needed.
     *
     * @return The base offset assigned to this batch.
     */
    fun append(records: ByteArray): Long = lock.write {
        require(records.size >= RecordBatch.BATCH_HEADER_SIZE) {
            "Records too small to contain a valid batch header"
        }

        val assignedBase = nextOffset
        val lastOffsetDelta = RecordBatch.readLastOffsetDelta(records)
        val maxTimestamp = readMaxTimestamp(records)

        // Rewrite BaseOffset in-place (CRC is not affected)
        RecordBatch.writeBaseOffset(records, 0, assignedBase)

        val lastOffset = assignedBase + lastOffsetDelta

        // Roll segment if the active one would exceed segmentBytes
        if (activeSegment().sizeInBytes() > 0 &&
            activeSegment().sizeInBytes() + records.size > config.segmentBytes) {
            rollSegment(lastOffset + 1)
        }

        activeSegment().append(records, assignedBase, lastOffset, maxTimestamp)
        nextOffset = lastOffset + 1

        assignedBase
    }

    /** Read up to maxBytes of records starting at fetchOffset. */
    fun read(fetchOffset: Long, maxBytes: Int): FetchDataInfo? {
        return lock.read fetchRecords@{
            if (fetchOffset >= nextOffset) return@fetchRecords null
            val entry = segments.floorEntry(fetchOffset) ?: segments.firstEntry()
            entry?.value?.read(fetchOffset, maxBytes)
        }
    }

    /** Log End Offset — next offset to be written. */
    fun logEndOffset(): Long = lock.read { nextOffset }

    /** Log Start Offset — base offset of the oldest segment. */
    fun logStartOffset(): Long = lock.read {
        segments.firstEntry()?.value?.baseOffset ?: 0L
    }

    /**
     * Find the earliest offset whose timestamp >= the given timestamp.
     * Searches across all segments using their time indexes.
     */
    fun getOffsetByTimestamp(timestamp: Long): Long? = lock.read {
        for ((_, seg) in segments.descendingMap()) {
            val entry = seg.timeIndex.lookup(timestamp) ?: continue
            if (entry.timestamp <= timestamp) return@read entry.offset
        }
        null
    }

    fun close() = lock.write {
        segments.values.forEach { it.close() }
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private fun rollSegment(newBaseOffset: Long) {
        // Do NOT close the old segment — it must remain readable for consumers at old offsets.
        // All segments are closed together in Log.close().
        val newSeg = LogSegment(newBaseOffset, dir, config)
        segments[newBaseOffset] = newSeg
    }

    /** Read MaxTimestamp from the batch header (bytes 35–42). */
    private fun readMaxTimestamp(bytes: ByteArray): Long {
        val pos = 35
        return ((bytes[pos].toLong() and 0xFF) shl 56) or
               ((bytes[pos + 1].toLong() and 0xFF) shl 48) or
               ((bytes[pos + 2].toLong() and 0xFF) shl 40) or
               ((bytes[pos + 3].toLong() and 0xFF) shl 32) or
               ((bytes[pos + 4].toLong() and 0xFF) shl 24) or
               ((bytes[pos + 5].toLong() and 0xFF) shl 16) or
               ((bytes[pos + 6].toLong() and 0xFF) shl 8) or
               (bytes[pos + 7].toLong() and 0xFF)
    }
}

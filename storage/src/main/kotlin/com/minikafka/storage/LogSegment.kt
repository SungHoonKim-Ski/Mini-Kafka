package com.minikafka.storage

import java.io.File
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.FileChannel

data class FetchDataInfo(
    val records: ByteArray,
    val baseOffset: Long,
    val lastOffset: Long
)

/**
 * A single segment of a partition log.
 *
 * Files on disk (all named with the base offset zero-padded to 20 digits):
 *   {baseOffset}.log        — raw RecordBatch bytes
 *   {baseOffset}.index      — sparse offset index
 *   {baseOffset}.timeindex  — sparse time index
 */
class LogSegment(
    val baseOffset: Long,
    dir: File,
    private val config: LogConfig
) {
    private val name = baseOffset.toString().padStart(20, '0')

    private val logFile      = File(dir, "$name.log")
    private val indexFile    = File(dir, "$name.index")
    private val timeIndexFile = File(dir, "$name.timeindex")

    private val logRaf: RandomAccessFile = RandomAccessFile(logFile, "rw")
    private val logChannel: FileChannel  = logRaf.channel

    val offsetIndex = OffsetIndex(indexFile, baseOffset, config.maxIndexSize)
    val timeIndex   = TimeIndex(timeIndexFile, baseOffset, config.maxIndexSize)

    // Bytes written since the last index entry was recorded
    private var bytesSinceLastIndex: Int = 0

    // Current write position = end of file
    private var writePosition: Long = logChannel.size()

    /**
     * Append pre-encoded RecordBatch bytes to this segment.
     *
     * @param records      Raw bytes of one RecordBatch (already offset-corrected).
     * @param baseOffset   First logical offset in the batch.
     * @param lastOffset   Last logical offset in the batch.
     * @param maxTimestamp Maximum timestamp seen in the batch.
     */
    @Suppress("UNUSED_PARAMETER")
    fun append(records: ByteArray, baseOffset: Long, lastOffset: Long, maxTimestamp: Long) {
        val filePosition = writePosition

        // Maybe record an index entry before writing
        if (bytesSinceLastIndex >= config.indexIntervalBytes || writePosition == 0L) {
            offsetIndex.append(baseOffset, filePosition.toInt())
            timeIndex.maybeAppend(maxTimestamp, baseOffset)
            bytesSinceLastIndex = 0
        }

        // Write bytes to log file
        val buf = ByteBuffer.wrap(records)
        while (buf.hasRemaining()) {
            writePosition += logChannel.write(buf, writePosition)
        }

        bytesSinceLastIndex += records.size
    }

    /**
     * Read records starting at or after startOffset, returning up to maxBytes.
     *
     * Uses the offset index to find a nearby file position, then scans forward
     * batch-by-batch to locate the exact offset.
     */
    fun read(startOffset: Long, maxBytes: Int): FetchDataInfo? {
        val fileSize = logChannel.size()
        if (fileSize == 0L) return null

        // Find the closest index entry <= startOffset
        val entry = offsetIndex.lookup(startOffset)
        var scanPos = entry?.position?.toLong() ?: 0L

        // Scan forward to find the first batch with baseOffset >= startOffset
        val headerBuf = ByteBuffer.allocate(RecordBatch.BATCH_HEADER_SIZE)
        while (scanPos < fileSize) {
            headerBuf.clear()
            var read = 0
            while (read < RecordBatch.BATCH_HEADER_SIZE && scanPos + read < fileSize) {
                val n = logChannel.read(headerBuf, scanPos + read)
                if (n <= 0) break
                read += n
            }
            if (read < RecordBatch.BATCH_HEADER_SIZE) break

            val headerBytes = headerBuf.array()
            val batchBaseOffset = RecordBatch.readBaseOffset(headerBytes)
            val batchLength     = RecordBatch.readBatchLength(headerBytes)
            val totalSize       = RecordBatch.totalBatchSize(batchLength)

            if (batchBaseOffset + RecordBatch.readLastOffsetDelta(headerBytes) < startOffset) {
                // This batch ends before our target — skip it
                scanPos += totalSize
                continue
            }

            if (batchBaseOffset > startOffset) {
                // Overshot — shouldn't happen with a correct index, but handle gracefully
                scanPos -= totalSize
                if (scanPos < 0) return null
                break
            }

            // batchBaseOffset <= startOffset <= lastOffset of batch — start reading here
            break
        }

        if (scanPos >= fileSize) return null

        // Read up to maxBytes starting from scanPos
        val toRead = minOf(maxBytes.toLong(), fileSize - scanPos).toInt()
        if (toRead <= 0) return null

        val data = ByteArray(toRead)
        val dataBuf = ByteBuffer.wrap(data)
        var totalRead = 0
        while (dataBuf.hasRemaining()) {
            val n = logChannel.read(dataBuf, scanPos + totalRead)
            if (n <= 0) break
            totalRead += n
        }
        if (totalRead == 0) return null

        val actualData = if (totalRead < toRead) data.copyOf(totalRead) else data

        // Parse out base and last offset from first batch
        if (actualData.size < RecordBatch.BATCH_HEADER_SIZE) return null
        val firstBase = RecordBatch.readBaseOffset(actualData)
        val firstLastOffsetDelta = RecordBatch.readLastOffsetDelta(actualData)
        val firstLast = firstBase + firstLastOffsetDelta

        return FetchDataInfo(
            records    = actualData,
            baseOffset = firstBase,
            lastOffset = firstLast
        )
    }

    fun sizeInBytes(): Long = logChannel.size()

    fun close() {
        if (!logChannel.isOpen) return
        offsetIndex.close()
        timeIndex.close()
        logChannel.close()
        logRaf.close()
    }
}

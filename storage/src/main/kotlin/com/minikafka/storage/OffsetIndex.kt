package com.minikafka.storage

import java.io.File
import java.io.RandomAccessFile
import java.nio.MappedByteBuffer
import java.nio.channels.FileChannel

data class IndexEntry(val offset: Long, val position: Int)

/**
 * Sparse offset-to-file-position index.
 *
 * File format: repeated entries of
 *   relativeOffset : int32  (offset - baseOffset)
 *   position       : int32
 * = 8 bytes per entry.
 *
 * Relative offsets are stored as unsigned int32, so the maximum span per
 * segment is ~2 GiB worth of offsets, which is fine for 1 GB segments.
 */
class OffsetIndex(
    private val file: File,
    private val baseOffset: Long,
    maxIndexSize: Int
) {
    private val ENTRY_SIZE = 8

    private val raf = RandomAccessFile(file, "rw")
    private var mmap: MappedByteBuffer

    // Number of entries currently written
    private var entries: Int = 0

    // Max number of entries the file can hold
    private val maxEntries: Int = maxIndexSize / ENTRY_SIZE

    init {
        // Truncate/extend to maxIndexSize so we can mmap the whole file
        raf.setLength(maxIndexSize.toLong())
        mmap = raf.channel.map(FileChannel.MapMode.READ_WRITE, 0, maxIndexSize.toLong())

        // Count existing entries (scan until we hit a zero relativeOffset at
        // a non-zero position, which isn't possible, so we check for the
        // sentinel: both fields == 0 means no entry written yet).
        // We walk forward until we find an all-zero 8-byte slot.
        var idx = 0
        while (idx < maxEntries) {
            val relOff = mmap.getInt(idx * ENTRY_SIZE)
            val pos    = mmap.getInt(idx * ENTRY_SIZE + 4)
            if (relOff == 0 && pos == 0 && idx > 0) break
            if (relOff == 0 && pos == 0 && idx == 0) {
                // Could be empty or first entry is actually (0,0). We trust
                // the file size heuristic: if the file was freshly created the
                // mmap is all zeros — entries = 0.
                break
            }
            idx++
        }
        entries = idx
    }

    /** Append an (offset, position) entry. */
    fun append(offset: Long, position: Int) {
        if (entries >= maxEntries) return
        val relativeOffset = (offset - baseOffset).toInt()
        val pos = entries * ENTRY_SIZE
        mmap.putInt(pos, relativeOffset)
        mmap.putInt(pos + 4, position)
        entries++
    }

    /**
     * Binary search for the largest entry whose offset <= targetOffset.
     * Returns null if no entry qualifies.
     */
    fun lookup(targetOffset: Long): IndexEntry? {
        if (entries == 0) return null
        val targetRelative = (targetOffset - baseOffset).toInt()

        var lo = 0
        var hi = entries - 1
        while (lo < hi) {
            val mid = (lo + hi + 1) / 2
            val midRel = mmap.getInt(mid * ENTRY_SIZE)
            if (midRel <= targetRelative) lo = mid else hi = mid - 1
        }
        val foundRel = mmap.getInt(lo * ENTRY_SIZE)
        if (foundRel > targetRelative) return null
        val foundPos = mmap.getInt(lo * ENTRY_SIZE + 4)
        return IndexEntry(baseOffset + foundRel, foundPos)
    }

    fun flush() {
        mmap.force()
    }

    fun close() {
        flush()
        // Trim file to actual size used
        raf.channel.truncate((entries * ENTRY_SIZE).toLong())
        raf.close()
    }
}

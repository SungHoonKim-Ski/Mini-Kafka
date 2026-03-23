package com.minikafka.storage

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.io.File
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class LogTest {

    private lateinit var tempDir: File
    private lateinit var log: Log

    @BeforeEach
    fun setup() {
        tempDir = File(System.getProperty("java.io.tmpdir"), "log-test-${System.currentTimeMillis()}")
        tempDir.mkdirs()
        log = Log(tempDir, LogConfig())
    }

    @AfterEach
    fun teardown() {
        log.close()
        tempDir.deleteRecursively()
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    /**
     * Builds a minimal valid RecordBatch byte array.
     *
     * Layout (61-byte header + optional padding to satisfy size constraints):
     *   0..7   BaseOffset   (int64) — will be overwritten by Log.append()
     *   8..11  BatchLength  (int32) — total bytes after this field
     *   23..26 LastOffsetDelta (int32)
     *   57..60 RecordCount  (int32)
     *   61+    dummy record payload
     */
    private fun makeRecordBatch(recordCount: Int = 1, payloadSize: Int = 10): ByteArray {
        val lastOffsetDelta = recordCount - 1
        // batchLength = everything after the batchLength field (bytes 12 onward)
        // = (BATCH_HEADER_SIZE - 12) + payloadSize = 49 + payloadSize
        val batchLength = 49 + payloadSize
        val totalSize = RecordBatch.BATCH_HEADER_SIZE + payloadSize

        val bytes = ByteArray(totalSize)
        // baseOffset = 0 (will be rewritten by Log.append)
        RecordBatch.writeBaseOffset(bytes, 0, 0L)
        // batchLength at bytes 8..11
        bytes[8] = (batchLength ushr 24).toByte()
        bytes[9] = (batchLength ushr 16).toByte()
        bytes[10] = (batchLength ushr 8).toByte()
        bytes[11] = batchLength.toByte()
        // magic = 2 at byte 16
        bytes[16] = 2
        // lastOffsetDelta at bytes 23..26
        bytes[23] = (lastOffsetDelta ushr 24).toByte()
        bytes[24] = (lastOffsetDelta ushr 16).toByte()
        bytes[25] = (lastOffsetDelta ushr 8).toByte()
        bytes[26] = lastOffsetDelta.toByte()
        // recordCount at bytes 57..60
        bytes[57] = (recordCount ushr 24).toByte()
        bytes[58] = (recordCount ushr 16).toByte()
        bytes[59] = (recordCount ushr 8).toByte()
        bytes[60] = recordCount.toByte()
        // dummy payload
        for (i in RecordBatch.BATCH_HEADER_SIZE until totalSize) bytes[i] = (i and 0xFF).toByte()
        return bytes
    }

    // ── logStartOffset and logEndOffset initial state ─────────────────────────

    @Test
    fun `logStartOffset returns 0 for empty log`() {
        assertEquals(0L, log.logStartOffset())
    }

    @Test
    fun `logEndOffset returns 0 for empty log`() {
        assertEquals(0L, log.logEndOffset())
    }

    // ── append assigns offsets ────────────────────────────────────────────────

    @Test
    fun `first append returns base offset 0`() {
        val batch = makeRecordBatch(recordCount = 1)
        val assignedOffset = log.append(batch)
        assertEquals(0L, assignedOffset)
    }

    @Test
    fun `second append base offset equals first batch record count`() {
        val batch1 = makeRecordBatch(recordCount = 3)
        val batch2 = makeRecordBatch(recordCount = 1)
        val offset1 = log.append(batch1)
        val offset2 = log.append(batch2)
        assertEquals(0L, offset1)
        assertEquals(3L, offset2)   // first batch had 3 records (offsets 0, 1, 2)
    }

    @Test
    fun `logEndOffset advances after each append`() {
        log.append(makeRecordBatch(recordCount = 2))
        assertEquals(2L, log.logEndOffset())
        log.append(makeRecordBatch(recordCount = 5))
        assertEquals(7L, log.logEndOffset())
    }

    @Test
    fun `logStartOffset stays 0 when only one segment exists`() {
        log.append(makeRecordBatch(recordCount = 5))
        assertEquals(0L, log.logStartOffset())
    }

    // ── read roundtrip ────────────────────────────────────────────────────────

    @Test
    fun `read after append returns data starting at base offset`() {
        val batch = makeRecordBatch(recordCount = 1)
        log.append(batch)

        val result = log.read(0L, Int.MAX_VALUE)
        assertNotNull(result)
        assertEquals(0L, result.baseOffset)
    }

    @Test
    fun `read returns null when fetchOffset equals logEndOffset`() {
        log.append(makeRecordBatch(recordCount = 1))
        val leo = log.logEndOffset()
        assertNull(log.read(leo, Int.MAX_VALUE))
    }

    @Test
    fun `read returns null when fetchOffset exceeds logEndOffset`() {
        log.append(makeRecordBatch(recordCount = 1))
        assertNull(log.read(100L, Int.MAX_VALUE))
    }

    @Test
    fun `read returns correct batch after multiple appends`() {
        log.append(makeRecordBatch(recordCount = 2))
        log.append(makeRecordBatch(recordCount = 1))

        // Reading from offset 0 should return first batch
        val result = log.read(0L, Int.MAX_VALUE)
        assertNotNull(result)
        assertEquals(0L, result.baseOffset)
    }

    @Test
    fun `read respects maxBytes limit`() {
        val batch = makeRecordBatch(recordCount = 1, payloadSize = 100)
        log.append(batch)

        val smallResult = log.read(0L, 30)
        // May return null or fewer bytes — implementation returns null when too small
        // The important thing is it does not return more than maxBytes
        if (smallResult != null) {
            assertTrue(smallResult.records.size <= 30)
        }
    }

    // ── segment rolling ───────────────────────────────────────────────────────

    @Test
    fun `segment rolls when active segment exceeds segmentBytes`() {
        val smallSegmentConfig = LogConfig(segmentBytes = 200)
        val rollingLog = Log(
            File(tempDir, "rolling"),
            smallSegmentConfig
        )
        try {
            // Each batch is 61 + 100 = 161 bytes. Two batches = 322 > 200, should roll.
            rollingLog.append(makeRecordBatch(recordCount = 1, payloadSize = 100))
            rollingLog.append(makeRecordBatch(recordCount = 1, payloadSize = 100))
            rollingLog.append(makeRecordBatch(recordCount = 1, payloadSize = 100))

            // After rolling, logEndOffset should reflect all appended batches
            assertEquals(3L, rollingLog.logEndOffset())

            // There should be more than one .log file in the directory
            val logFiles = File(tempDir, "rolling").listFiles { f -> f.extension == "log" }
            assertNotNull(logFiles)
            assertTrue(logFiles.size >= 2, "Expected segment roll to create multiple .log files, found ${logFiles.size}")
        } finally {
            rollingLog.close()
        }
    }

    @Test
    fun `data survives segment roll and remains readable`() {
        val smallSegmentConfig = LogConfig(segmentBytes = 200)
        val rollingLog = Log(
            File(tempDir, "rolling-read"),
            smallSegmentConfig
        )
        try {
            rollingLog.append(makeRecordBatch(recordCount = 1, payloadSize = 100))
            rollingLog.append(makeRecordBatch(recordCount = 1, payloadSize = 100))

            // Both batches should be readable
            val result0 = rollingLog.read(0L, Int.MAX_VALUE)
            assertNotNull(result0, "Expected batch at offset 0 to be readable after segment roll")
            assertEquals(0L, result0.baseOffset)
        } finally {
            rollingLog.close()
        }
    }
}

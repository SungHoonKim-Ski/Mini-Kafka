package com.minikafka.storage

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

/**
 * Unit tests for RecordBatch header field readers/writers.
 *
 * Kafka RecordBatch wire format (magic v2):
 *   0..7   BaseOffset          (int64)
 *   8..11  BatchLength         (int32)
 *   12..15 PartitionLeaderEpoch (int32)
 *   16     Magic               (int8)
 *   17..20 CRC                 (int32)
 *   21..22 Attributes          (int16)
 *   23..26 LastOffsetDelta     (int32)
 *   27..34 FirstTimestamp      (int64)
 *   35..42 MaxTimestamp        (int64)
 *   43..50 ProducerId          (int64)
 *   51..52 ProducerEpoch       (int16)
 *   53..56 BaseSequence        (int32)
 *   57..60 RecordCount         (int32)
 */
class RecordBatchTest {

    /** Build a minimal 61-byte header with specified field values. */
    private fun buildHeader(
        baseOffset: Long = 0L,
        batchLength: Int = 49,   // 61 - 12 = 49 (covers from byte 12 onward)
        lastOffsetDelta: Int = 0,
        recordCount: Int = 1
    ): ByteArray {
        val bytes = ByteArray(RecordBatch.BATCH_HEADER_SIZE)
        // Write baseOffset at bytes 0..7
        RecordBatch.writeBaseOffset(bytes, 0, baseOffset)
        // Write batchLength at bytes 8..11
        bytes[8] = (batchLength ushr 24).toByte()
        bytes[9] = (batchLength ushr 16).toByte()
        bytes[10] = (batchLength ushr 8).toByte()
        bytes[11] = batchLength.toByte()
        // Write lastOffsetDelta at bytes 23..26
        bytes[23] = (lastOffsetDelta ushr 24).toByte()
        bytes[24] = (lastOffsetDelta ushr 16).toByte()
        bytes[25] = (lastOffsetDelta ushr 8).toByte()
        bytes[26] = lastOffsetDelta.toByte()
        // Write recordCount at bytes 57..60
        bytes[57] = (recordCount ushr 24).toByte()
        bytes[58] = (recordCount ushr 16).toByte()
        bytes[59] = (recordCount ushr 8).toByte()
        bytes[60] = recordCount.toByte()
        return bytes
    }

    // ── readBaseOffset ───────────────────────────────────────────────────────

    @Test
    fun `readBaseOffset returns zero from zeroed header`() {
        val bytes = ByteArray(RecordBatch.BATCH_HEADER_SIZE)
        assertEquals(0L, RecordBatch.readBaseOffset(bytes))
    }

    @Test
    fun `readBaseOffset returns written value`() {
        val bytes = buildHeader(baseOffset = 42L)
        assertEquals(42L, RecordBatch.readBaseOffset(bytes))
    }

    @Test
    fun `readBaseOffset handles large offset`() {
        val bytes = buildHeader(baseOffset = 1_000_000_000L)
        assertEquals(1_000_000_000L, RecordBatch.readBaseOffset(bytes))
    }

    // ── writeBaseOffset ──────────────────────────────────────────────────────

    @Test
    fun `writeBaseOffset then readBaseOffset roundtrip`() {
        val bytes = ByteArray(RecordBatch.BATCH_HEADER_SIZE)
        RecordBatch.writeBaseOffset(bytes, 0, 99L)
        assertEquals(99L, RecordBatch.readBaseOffset(bytes))
    }

    @Test
    fun `writeBaseOffset overwrites existing value`() {
        val bytes = buildHeader(baseOffset = 10L)
        RecordBatch.writeBaseOffset(bytes, 0, 20L)
        assertEquals(20L, RecordBatch.readBaseOffset(bytes))
    }

    @Test
    fun `writeBaseOffset with non-zero starting offset parameter`() {
        val bytes = ByteArray(RecordBatch.BATCH_HEADER_SIZE + 8)
        RecordBatch.writeBaseOffset(bytes, 8, 55L)
        assertEquals(55L, RecordBatch.readBaseOffset(bytes, 8))
    }

    // ── readBatchLength ──────────────────────────────────────────────────────

    @Test
    fun `readBatchLength returns value written at bytes 8-11`() {
        val bytes = buildHeader(batchLength = 200)
        assertEquals(200, RecordBatch.readBatchLength(bytes))
    }

    @Test
    fun `readBatchLength returns minimum valid value`() {
        val bytes = buildHeader(batchLength = 49)
        assertEquals(49, RecordBatch.readBatchLength(bytes))
    }

    // ── readLastOffsetDelta ──────────────────────────────────────────────────

    @Test
    fun `readLastOffsetDelta returns zero for single-record batch`() {
        val bytes = buildHeader(lastOffsetDelta = 0)
        assertEquals(0, RecordBatch.readLastOffsetDelta(bytes))
    }

    @Test
    fun `readLastOffsetDelta returns count minus one for multi-record batch`() {
        val bytes = buildHeader(lastOffsetDelta = 4)
        assertEquals(4, RecordBatch.readLastOffsetDelta(bytes))
    }

    // ── readRecordCount ──────────────────────────────────────────────────────

    @Test
    fun `readRecordCount returns one for single-record batch`() {
        val bytes = buildHeader(recordCount = 1)
        assertEquals(1, RecordBatch.readRecordCount(bytes))
    }

    @Test
    fun `readRecordCount returns correct count for multi-record batch`() {
        val bytes = buildHeader(recordCount = 10)
        assertEquals(10, RecordBatch.readRecordCount(bytes))
    }

    // ── totalBatchSize ───────────────────────────────────────────────────────

    @Test
    fun `totalBatchSize equals batchLength plus 12`() {
        // totalBatchSize = 8 (baseOffset) + 4 (batchLength field) + batchLength
        assertEquals(12 + 49, RecordBatch.totalBatchSize(49))
    }

    @Test
    fun `totalBatchSize for zero batchLength`() {
        assertEquals(12, RecordBatch.totalBatchSize(0))
    }

    @Test
    fun `totalBatchSize for large batchLength`() {
        assertEquals(12 + 1024, RecordBatch.totalBatchSize(1024))
    }

    // ── BATCH_HEADER_SIZE constant ───────────────────────────────────────────

    @Test
    fun `BATCH_HEADER_SIZE is 61 bytes`() {
        assertEquals(61, RecordBatch.BATCH_HEADER_SIZE)
    }
}

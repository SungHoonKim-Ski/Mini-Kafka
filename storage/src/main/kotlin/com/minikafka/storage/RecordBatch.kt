package com.minikafka.storage

/**
 * Utility object for reading/writing RecordBatch header fields from raw bytes.
 *
 * Kafka RecordBatch wire format (magic v2):
 *   0..7   BaseOffset          (int64)
 *   8..11  BatchLength         (int32) — length of everything after this field
 *   12..15 PartitionLeaderEpoch (int32)
 *   16     Magic               (int8)
 *   17..20 CRC                 (int32) — covers bytes 21 onward
 *   21..22 Attributes          (int16)
 *   23..26 LastOffsetDelta     (int32)
 *   27..34 FirstTimestamp      (int64)
 *   35..42 MaxTimestamp        (int64)
 *   43..50 ProducerId          (int64)
 *   51..52 ProducerEpoch       (int16)
 *   53..56 BaseSequence        (int32)
 *   57..60 RecordCount         (int32)
 *   61+    Records
 *
 * Total header size = 61 bytes (8+4+4+1+4+2+4+8+8+8+2+4+4)
 *
 * Key insight: CRC covers bytes 21+, so rewriting BaseOffset (0–7) does NOT
 * invalidate the CRC.
 */
object RecordBatch {

    const val BATCH_HEADER_SIZE = 61

    // Field offsets within the batch header
    private const val BASE_OFFSET_OFFSET = 0
    private const val BATCH_LENGTH_OFFSET = 8
    private const val LAST_OFFSET_DELTA_OFFSET = 23
    private const val RECORD_COUNT_OFFSET = 57

    // ── BaseOffset ──────────────────────────────────────────────────────────

    fun readBaseOffset(bytes: ByteArray, offset: Int = 0): Long {
        return ((bytes[offset].toLong() and 0xFF) shl 56) or
               ((bytes[offset + 1].toLong() and 0xFF) shl 48) or
               ((bytes[offset + 2].toLong() and 0xFF) shl 40) or
               ((bytes[offset + 3].toLong() and 0xFF) shl 32) or
               ((bytes[offset + 4].toLong() and 0xFF) shl 24) or
               ((bytes[offset + 5].toLong() and 0xFF) shl 16) or
               ((bytes[offset + 6].toLong() and 0xFF) shl 8) or
               (bytes[offset + 7].toLong() and 0xFF)
    }

    fun writeBaseOffset(bytes: ByteArray, offset: Int = 0, value: Long) {
        bytes[offset]     = (value ushr 56).toByte()
        bytes[offset + 1] = (value ushr 48).toByte()
        bytes[offset + 2] = (value ushr 40).toByte()
        bytes[offset + 3] = (value ushr 32).toByte()
        bytes[offset + 4] = (value ushr 24).toByte()
        bytes[offset + 5] = (value ushr 16).toByte()
        bytes[offset + 6] = (value ushr 8).toByte()
        bytes[offset + 7] = value.toByte()
    }

    // ── BatchLength ─────────────────────────────────────────────────────────

    fun readBatchLength(bytes: ByteArray, offset: Int = 0): Int {
        val pos = offset + BATCH_LENGTH_OFFSET
        return ((bytes[pos].toInt() and 0xFF) shl 24) or
               ((bytes[pos + 1].toInt() and 0xFF) shl 16) or
               ((bytes[pos + 2].toInt() and 0xFF) shl 8) or
               (bytes[pos + 3].toInt() and 0xFF)
    }

    // ── LastOffsetDelta ──────────────────────────────────────────────────────

    fun readLastOffsetDelta(bytes: ByteArray, offset: Int = 0): Int {
        val pos = offset + LAST_OFFSET_DELTA_OFFSET
        return ((bytes[pos].toInt() and 0xFF) shl 24) or
               ((bytes[pos + 1].toInt() and 0xFF) shl 16) or
               ((bytes[pos + 2].toInt() and 0xFF) shl 8) or
               (bytes[pos + 3].toInt() and 0xFF)
    }

    // ── RecordCount ──────────────────────────────────────────────────────────

    fun readRecordCount(bytes: ByteArray, offset: Int = 0): Int {
        val pos = offset + RECORD_COUNT_OFFSET
        return ((bytes[pos].toInt() and 0xFF) shl 24) or
               ((bytes[pos + 1].toInt() and 0xFF) shl 16) or
               ((bytes[pos + 2].toInt() and 0xFF) shl 8) or
               (bytes[pos + 3].toInt() and 0xFF)
    }

    // ── Size helpers ─────────────────────────────────────────────────────────

    /**
     * Total bytes occupied by the batch on disk:
     *   8 (baseOffset) + 4 (batchLength field) + batchLength
     */
    fun totalBatchSize(batchLength: Int): Int = batchLength + 8 + 4
}

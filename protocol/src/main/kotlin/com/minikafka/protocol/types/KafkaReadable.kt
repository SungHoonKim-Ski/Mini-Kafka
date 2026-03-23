package com.minikafka.protocol.types

import io.netty.buffer.ByteBuf

/**
 * Reader for Kafka binary protocol primitives, wrapping a Netty [ByteBuf].
 *
 * Kafka uses two encoding families for variable-length fields:
 * - **Legacy (pre-flexible):** length-prefixed with fixed-width integers
 *   (int16 for strings, int32 for bytes/arrays).
 * - **Compact / flexible (KIP-482):** length-prefixed with unsigned varints.
 *   Flexible versions also carry tagged fields at the end of each struct.
 *
 * Most read methods offer a `flexible: Boolean` overload that dispatches to the
 * correct encoding, so callers simply pass `ApiKey.isFlexible(version)`.
 */
class KafkaReadable(private val buf: ByteBuf) {

    val readerIndex: Int get() = buf.readerIndex()
    val readableBytes: Int get() = buf.readableBytes()

    fun readInt8(): Byte = buf.readByte()
    fun readInt16(): Short = buf.readShort()
    fun readInt32(): Int = buf.readInt()
    fun readInt64(): Long = buf.readLong()
    fun readBoolean(): Boolean = buf.readByte().toInt() != 0

    fun readUnsignedVarint(): Int {
        var value = 0
        var shift = 0
        var b: Int
        do {
            b = buf.readByte().toInt() and 0xFF
            value = value or ((b and 0x7F) shl shift)
            shift += 7
            if (shift > 35) throw IllegalArgumentException("Varint too long")
        } while (b and 0x80 != 0)
        return value
    }

    fun readVarint(): Int {
        val raw = readUnsignedVarint()
        return (raw ushr 1) xor -(raw and 1) // ZigZag decode
    }

    fun readVarlong(): Long {
        var value = 0L
        var shift = 0
        var b: Int
        do {
            b = buf.readByte().toInt() and 0xFF
            value = value or ((b.toLong() and 0x7FL) shl shift)
            shift += 7
            if (shift > 70) throw IllegalArgumentException("Varlong too long")
        } while (b and 0x80 != 0)
        return (value ushr 1) xor -(value and 1L) // ZigZag decode
    }

    // Legacy string (int16 length prefix)
    fun readString(): String? {
        val len = buf.readShort().toInt()
        if (len < 0) return null
        val bytes = ByteArray(len)
        buf.readBytes(bytes)
        return String(bytes, Charsets.UTF_8)
    }

    // Compact string (uvarint length+1 prefix)
    fun readCompactString(): String? {
        val len = readUnsignedVarint() - 1
        if (len < 0) return null
        val bytes = ByteArray(len)
        buf.readBytes(bytes)
        return String(bytes, Charsets.UTF_8)
    }

    fun readNullableString(): String? = readString()
    fun readCompactNullableString(): String? = readCompactString()

    // Legacy bytes (int32 length prefix)
    fun readBytes(): ByteArray? {
        val len = buf.readInt()
        if (len < 0) return null
        val bytes = ByteArray(len)
        buf.readBytes(bytes)
        return bytes
    }

    // Compact bytes (uvarint length+1 prefix)
    fun readCompactBytes(): ByteArray? {
        val len = readUnsignedVarint() - 1
        if (len < 0) return null
        val bytes = ByteArray(len)
        buf.readBytes(bytes)
        return bytes
    }

    // Legacy array count (int32)
    fun readArrayLength(): Int = buf.readInt()

    // Compact array count (uvarint count+1)
    fun readCompactArrayLength(): Int = readUnsignedVarint() - 1

    fun readArrayLength(flexible: Boolean): Int =
        if (flexible) readCompactArrayLength() else readArrayLength()

    fun readString(flexible: Boolean): String? =
        if (flexible) readCompactString() else readString()

    fun readNullableString(flexible: Boolean): String? =
        if (flexible) readCompactNullableString() else readNullableString()

    fun readBytes(flexible: Boolean): ByteArray? =
        if (flexible) readCompactBytes() else readBytes()

    // Read records as raw ByteBuf slice (zero-copy for produce path)
    fun readRecords(flexible: Boolean): ByteBuf? {
        val len = if (flexible) readUnsignedVarint() - 1 else buf.readInt()
        if (len <= 0) return null
        val slice = buf.readRetainedSlice(len)
        return slice
    }

    // Tagged fields
    fun readTaggedFields(): Map<Int, ByteArray> {
        val numFields = readUnsignedVarint()
        if (numFields == 0) return emptyMap()
        val fields = LinkedHashMap<Int, ByteArray>(numFields)
        repeat(numFields) {
            val tag = readUnsignedVarint()
            val size = readUnsignedVarint()
            val data = ByteArray(size)
            buf.readBytes(data)
            fields[tag] = data
        }
        return fields
    }

    fun skipTaggedFields() {
        val numFields = readUnsignedVarint()
        repeat(numFields) {
            readUnsignedVarint() // tag
            val size = readUnsignedVarint()
            buf.skipBytes(size)
        }
    }

    fun skipBytes(count: Int) {
        buf.skipBytes(count)
    }

    fun readRawBytes(count: Int): ByteArray {
        val bytes = ByteArray(count)
        buf.readBytes(bytes)
        return bytes
    }

    fun readSlice(length: Int): ByteBuf = buf.readRetainedSlice(length)
}

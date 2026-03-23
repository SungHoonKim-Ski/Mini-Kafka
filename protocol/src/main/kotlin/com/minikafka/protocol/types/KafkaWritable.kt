package com.minikafka.protocol.types

import io.netty.buffer.ByteBuf

/**
 * Writer for Kafka binary protocol primitives, wrapping a Netty [ByteBuf].
 *
 * Mirror of [KafkaReadable] for the write path. Supports both legacy
 * (fixed-width length prefixes) and compact/flexible (unsigned varint prefixes,
 * KIP-482) encoding families. Methods with a `flexible: Boolean` parameter
 * dispatch to the correct encoding automatically.
 */
class KafkaWritable(private val buf: ByteBuf) {

    val writerIndex: Int get() = buf.writerIndex()

    fun writeInt8(value: Byte) { buf.writeByte(value.toInt()) }
    fun writeInt16(value: Short) { buf.writeShort(value.toInt()) }
    fun writeInt32(value: Int) { buf.writeInt(value) }
    fun writeInt64(value: Long) { buf.writeLong(value) }
    fun writeBoolean(value: Boolean) { buf.writeByte(if (value) 1 else 0) }

    fun writeUnsignedVarint(value: Int) {
        var v = value
        while (v and 0x7F.inv() != 0) {
            buf.writeByte((v and 0x7F) or 0x80)
            v = v ushr 7
        }
        buf.writeByte(v)
    }

    fun writeVarint(value: Int) {
        writeUnsignedVarint((value shl 1) xor (value shr 31)) // ZigZag encode
    }

    fun writeVarlong(value: Long) {
        val zigzag = (value shl 1) xor (value shr 63)
        var v = zigzag
        while (v and 0x7FL.inv() != 0L) {
            buf.writeByte(((v and 0x7FL) or 0x80L).toInt())
            v = v ushr 7
        }
        buf.writeByte(v.toInt())
    }

    // Legacy string (int16 length prefix)
    fun writeString(value: String?) {
        if (value == null) {
            buf.writeShort(-1)
            return
        }
        val bytes = value.toByteArray(Charsets.UTF_8)
        buf.writeShort(bytes.size)
        buf.writeBytes(bytes)
    }

    // Compact string (uvarint length+1 prefix)
    fun writeCompactString(value: String?) {
        if (value == null) {
            writeUnsignedVarint(0)
            return
        }
        val bytes = value.toByteArray(Charsets.UTF_8)
        writeUnsignedVarint(bytes.size + 1)
        buf.writeBytes(bytes)
    }

    fun writeNullableString(value: String?) = writeString(value)
    fun writeCompactNullableString(value: String?) = writeCompactString(value)

    // Legacy bytes (int32 length prefix)
    fun writeBytes(value: ByteArray?) {
        if (value == null) {
            buf.writeInt(-1)
            return
        }
        buf.writeInt(value.size)
        buf.writeBytes(value)
    }

    // Compact bytes (uvarint length+1 prefix)
    fun writeCompactBytes(value: ByteArray?) {
        if (value == null) {
            writeUnsignedVarint(0)
            return
        }
        writeUnsignedVarint(value.size + 1)
        buf.writeBytes(value)
    }

    // Legacy array length (int32)
    fun writeArrayLength(count: Int) { buf.writeInt(count) }

    // Compact array length (uvarint count+1)
    fun writeCompactArrayLength(count: Int) { writeUnsignedVarint(count + 1) }

    fun writeArrayLength(count: Int, flexible: Boolean) {
        if (flexible) writeCompactArrayLength(count) else writeArrayLength(count)
    }

    fun writeString(value: String?, flexible: Boolean) {
        if (flexible) writeCompactString(value) else writeString(value)
    }

    fun writeNullableString(value: String?, flexible: Boolean) {
        if (flexible) writeCompactNullableString(value) else writeNullableString(value)
    }

    fun writeBytes(value: ByteArray?, flexible: Boolean) {
        if (flexible) writeCompactBytes(value) else writeBytes(value)
    }

    // Write records as raw bytes (zero-copy for fetch path)
    fun writeRecords(records: ByteBuf?, flexible: Boolean) {
        if (records == null) {
            if (flexible) writeUnsignedVarint(0) else buf.writeInt(-1)
            return
        }
        val len = records.readableBytes()
        if (flexible) writeUnsignedVarint(len + 1) else buf.writeInt(len)
        buf.writeBytes(records)
    }

    fun writeRecords(records: ByteArray?, flexible: Boolean) {
        if (records == null) {
            if (flexible) writeUnsignedVarint(0) else buf.writeInt(-1)
            return
        }
        if (flexible) writeUnsignedVarint(records.size + 1) else buf.writeInt(records.size)
        buf.writeBytes(records)
    }

    // Empty tagged fields
    fun writeEmptyTaggedFields() { writeUnsignedVarint(0) }

    fun writeRawBytes(bytes: ByteArray) { buf.writeBytes(bytes) }
    fun writeRawBytes(src: ByteBuf) { buf.writeBytes(src) }

    fun buffer(): ByteBuf = buf
}

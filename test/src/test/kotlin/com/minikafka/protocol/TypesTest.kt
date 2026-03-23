package com.minikafka.protocol

import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable
import io.netty.buffer.Unpooled
import org.junit.jupiter.api.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull

class TypesTest {

    private fun newBuf() = Unpooled.buffer()

    // ── int8 ─────────────────────────────────────────────────────────────────

    @Test
    fun `int8 roundtrip positive value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt8(42)
        assertEquals(42.toByte(), KafkaReadable(buf).readInt8())
    }

    @Test
    fun `int8 roundtrip negative value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt8(-1)
        assertEquals((-1).toByte(), KafkaReadable(buf).readInt8())
    }

    @Test
    fun `int8 roundtrip min and max`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        w.writeInt8(Byte.MIN_VALUE)
        w.writeInt8(Byte.MAX_VALUE)
        val r = KafkaReadable(buf)
        assertEquals(Byte.MIN_VALUE, r.readInt8())
        assertEquals(Byte.MAX_VALUE, r.readInt8())
    }

    // ── int16 ────────────────────────────────────────────────────────────────

    @Test
    fun `int16 roundtrip positive value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt16(1000)
        assertEquals(1000.toShort(), KafkaReadable(buf).readInt16())
    }

    @Test
    fun `int16 roundtrip negative value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt16(-1)
        assertEquals((-1).toShort(), KafkaReadable(buf).readInt16())
    }

    @Test
    fun `int16 roundtrip min and max`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        w.writeInt16(Short.MIN_VALUE)
        w.writeInt16(Short.MAX_VALUE)
        val r = KafkaReadable(buf)
        assertEquals(Short.MIN_VALUE, r.readInt16())
        assertEquals(Short.MAX_VALUE, r.readInt16())
    }

    // ── int32 ────────────────────────────────────────────────────────────────

    @Test
    fun `int32 roundtrip positive value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt32(100_000)
        assertEquals(100_000, KafkaReadable(buf).readInt32())
    }

    @Test
    fun `int32 roundtrip negative value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt32(-42)
        assertEquals(-42, KafkaReadable(buf).readInt32())
    }

    @Test
    fun `int32 roundtrip min and max`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        w.writeInt32(Int.MIN_VALUE)
        w.writeInt32(Int.MAX_VALUE)
        val r = KafkaReadable(buf)
        assertEquals(Int.MIN_VALUE, r.readInt32())
        assertEquals(Int.MAX_VALUE, r.readInt32())
    }

    // ── int64 ────────────────────────────────────────────────────────────────

    @Test
    fun `int64 roundtrip positive value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt64(1_000_000_000_000L)
        assertEquals(1_000_000_000_000L, KafkaReadable(buf).readInt64())
    }

    @Test
    fun `int64 roundtrip negative value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeInt64(-1L)
        assertEquals(-1L, KafkaReadable(buf).readInt64())
    }

    @Test
    fun `int64 roundtrip min and max`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        w.writeInt64(Long.MIN_VALUE)
        w.writeInt64(Long.MAX_VALUE)
        val r = KafkaReadable(buf)
        assertEquals(Long.MIN_VALUE, r.readInt64())
        assertEquals(Long.MAX_VALUE, r.readInt64())
    }

    // ── boolean ──────────────────────────────────────────────────────────────

    @Test
    fun `boolean roundtrip true`() {
        val buf = newBuf()
        KafkaWritable(buf).writeBoolean(true)
        assertEquals(true, KafkaReadable(buf).readBoolean())
    }

    @Test
    fun `boolean roundtrip false`() {
        val buf = newBuf()
        KafkaWritable(buf).writeBoolean(false)
        assertEquals(false, KafkaReadable(buf).readBoolean())
    }

    // ── unsigned varint ──────────────────────────────────────────────────────

    @Test
    fun `unsigned varint roundtrip zero`() {
        val buf = newBuf()
        KafkaWritable(buf).writeUnsignedVarint(0)
        assertEquals(0, KafkaReadable(buf).readUnsignedVarint())
    }

    @Test
    fun `unsigned varint roundtrip 127 uses one byte`() {
        val buf = newBuf()
        KafkaWritable(buf).writeUnsignedVarint(127)
        assertEquals(127, KafkaReadable(buf).readUnsignedVarint())
        assertEquals(1, buf.writerIndex())
    }

    @Test
    fun `unsigned varint roundtrip 128 uses two bytes`() {
        val buf = newBuf()
        KafkaWritable(buf).writeUnsignedVarint(128)
        assertEquals(128, KafkaReadable(buf).readUnsignedVarint())
        assertEquals(2, buf.writerIndex())
    }

    @Test
    fun `unsigned varint roundtrip 16383`() {
        val buf = newBuf()
        KafkaWritable(buf).writeUnsignedVarint(16383)
        assertEquals(16383, KafkaReadable(buf).readUnsignedVarint())
    }

    @Test
    fun `unsigned varint roundtrip 16384`() {
        val buf = newBuf()
        KafkaWritable(buf).writeUnsignedVarint(16384)
        assertEquals(16384, KafkaReadable(buf).readUnsignedVarint())
    }

    @Test
    fun `unsigned varint roundtrip large value`() {
        val buf = newBuf()
        KafkaWritable(buf).writeUnsignedVarint(Int.MAX_VALUE)
        assertEquals(Int.MAX_VALUE, KafkaReadable(buf).readUnsignedVarint())
    }

    // ── varint (zigzag) ──────────────────────────────────────────────────────

    @Test
    fun `varint roundtrip zero`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(0)
        assertEquals(0, KafkaReadable(buf).readVarint())
    }

    @Test
    fun `varint roundtrip minus one`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(-1)
        assertEquals(-1, KafkaReadable(buf).readVarint())
    }

    @Test
    fun `varint roundtrip one`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(1)
        assertEquals(1, KafkaReadable(buf).readVarint())
    }

    @Test
    fun `varint roundtrip minus 64`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(-64)
        assertEquals(-64, KafkaReadable(buf).readVarint())
    }

    @Test
    fun `varint roundtrip 64`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(64)
        assertEquals(64, KafkaReadable(buf).readVarint())
    }

    @Test
    fun `varint roundtrip Int MAX_VALUE`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(Int.MAX_VALUE)
        assertEquals(Int.MAX_VALUE, KafkaReadable(buf).readVarint())
    }

    @Test
    fun `varint roundtrip Int MIN_VALUE`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarint(Int.MIN_VALUE)
        assertEquals(Int.MIN_VALUE, KafkaReadable(buf).readVarint())
    }

    // ── varlong ──────────────────────────────────────────────────────────────

    @Test
    fun `varlong roundtrip zero`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarlong(0L)
        assertEquals(0L, KafkaReadable(buf).readVarlong())
    }

    @Test
    fun `varlong roundtrip minus one`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarlong(-1L)
        assertEquals(-1L, KafkaReadable(buf).readVarlong())
    }

    @Test
    fun `varlong roundtrip Long MAX_VALUE`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarlong(Long.MAX_VALUE)
        assertEquals(Long.MAX_VALUE, KafkaReadable(buf).readVarlong())
    }

    @Test
    fun `varlong roundtrip Long MIN_VALUE`() {
        val buf = newBuf()
        KafkaWritable(buf).writeVarlong(Long.MIN_VALUE)
        assertEquals(Long.MIN_VALUE, KafkaReadable(buf).readVarlong())
    }

    // ── legacy string ────────────────────────────────────────────────────────

    @Test
    fun `legacy string roundtrip null`() {
        val buf = newBuf()
        KafkaWritable(buf).writeString(null)
        assertNull(KafkaReadable(buf).readString())
    }

    @Test
    fun `legacy string roundtrip empty string`() {
        val buf = newBuf()
        KafkaWritable(buf).writeString("")
        assertEquals("", KafkaReadable(buf).readString())
    }

    @Test
    fun `legacy string roundtrip hello`() {
        val buf = newBuf()
        KafkaWritable(buf).writeString("hello")
        assertEquals("hello", KafkaReadable(buf).readString())
    }

    // ── compact string ───────────────────────────────────────────────────────

    @Test
    fun `compact string roundtrip null`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactString(null)
        assertNull(KafkaReadable(buf).readCompactString())
    }

    @Test
    fun `compact string roundtrip empty string`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactString("")
        assertEquals("", KafkaReadable(buf).readCompactString())
    }

    @Test
    fun `compact string roundtrip hello`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactString("hello")
        assertEquals("hello", KafkaReadable(buf).readCompactString())
    }

    // ── legacy bytes ─────────────────────────────────────────────────────────

    @Test
    fun `legacy bytes roundtrip null`() {
        val buf = newBuf()
        KafkaWritable(buf).writeBytes(null as ByteArray?)
        assertNull(KafkaReadable(buf).readBytes())
    }

    @Test
    fun `legacy bytes roundtrip empty array`() {
        val buf = newBuf()
        KafkaWritable(buf).writeBytes(ByteArray(0))
        assertContentEquals(ByteArray(0), KafkaReadable(buf).readBytes())
    }

    @Test
    fun `legacy bytes roundtrip array with values`() {
        val buf = newBuf()
        val data = byteArrayOf(1, 2, 3)
        KafkaWritable(buf).writeBytes(data)
        assertContentEquals(data, KafkaReadable(buf).readBytes())
    }

    // ── compact bytes ────────────────────────────────────────────────────────

    @Test
    fun `compact bytes roundtrip null`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactBytes(null)
        assertNull(KafkaReadable(buf).readCompactBytes())
    }

    @Test
    fun `compact bytes roundtrip empty array`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactBytes(ByteArray(0))
        assertContentEquals(ByteArray(0), KafkaReadable(buf).readCompactBytes())
    }

    @Test
    fun `compact bytes roundtrip array with values`() {
        val buf = newBuf()
        val data = byteArrayOf(1, 2, 3)
        KafkaWritable(buf).writeCompactBytes(data)
        assertContentEquals(data, KafkaReadable(buf).readCompactBytes())
    }

    // ── legacy array length ──────────────────────────────────────────────────

    @Test
    fun `legacy array length roundtrip zero`() {
        val buf = newBuf()
        KafkaWritable(buf).writeArrayLength(0)
        assertEquals(0, KafkaReadable(buf).readArrayLength())
    }

    @Test
    fun `legacy array length roundtrip negative one signals null array`() {
        val buf = newBuf()
        KafkaWritable(buf).writeArrayLength(-1)
        assertEquals(-1, KafkaReadable(buf).readArrayLength())
    }

    @Test
    fun `legacy array length roundtrip positive count`() {
        val buf = newBuf()
        KafkaWritable(buf).writeArrayLength(5)
        assertEquals(5, KafkaReadable(buf).readArrayLength())
    }

    // ── compact array length ─────────────────────────────────────────────────

    @Test
    fun `compact array length roundtrip zero`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactArrayLength(0)
        assertEquals(0, KafkaReadable(buf).readCompactArrayLength())
    }

    @Test
    fun `compact array length roundtrip positive count`() {
        val buf = newBuf()
        KafkaWritable(buf).writeCompactArrayLength(5)
        assertEquals(5, KafkaReadable(buf).readCompactArrayLength())
    }

    // ── tagged fields ────────────────────────────────────────────────────────

    @Test
    fun `tagged fields roundtrip empty`() {
        val buf = newBuf()
        KafkaWritable(buf).writeEmptyTaggedFields()
        val fields = KafkaReadable(buf).readTaggedFields()
        assertEquals(0, fields.size)
    }

    @Test
    fun `tagged fields roundtrip one field`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        // Manually write one tagged field: tag=1, size=3, data=[0xAA, 0xBB, 0xCC]
        val fieldData = byteArrayOf(0xAA.toByte(), 0xBB.toByte(), 0xCC.toByte())
        w.writeUnsignedVarint(1)       // numFields
        w.writeUnsignedVarint(1)       // tag
        w.writeUnsignedVarint(3)       // size
        w.writeRawBytes(fieldData)

        val fields = KafkaReadable(buf).readTaggedFields()
        assertEquals(1, fields.size)
        assertContentEquals(fieldData, fields[1])
    }

    @Test
    fun `tagged fields roundtrip multiple fields`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        val data0 = byteArrayOf(1)
        val data1 = byteArrayOf(2, 3)
        w.writeUnsignedVarint(2)       // numFields
        w.writeUnsignedVarint(0)       // tag 0
        w.writeUnsignedVarint(1)       // size
        w.writeRawBytes(data0)
        w.writeUnsignedVarint(1)       // tag 1
        w.writeUnsignedVarint(2)       // size
        w.writeRawBytes(data1)

        val fields = KafkaReadable(buf).readTaggedFields()
        assertEquals(2, fields.size)
        assertContentEquals(data0, fields[0])
        assertContentEquals(data1, fields[1])
    }

    @Test
    fun `skipTaggedFields skips all tagged field bytes`() {
        val buf = newBuf()
        val w = KafkaWritable(buf)
        // Write one tagged field then a sentinel int32
        w.writeUnsignedVarint(1)       // numFields
        w.writeUnsignedVarint(0)       // tag
        w.writeUnsignedVarint(2)       // size
        w.writeRawBytes(byteArrayOf(0xFF.toByte(), 0xFE.toByte()))
        w.writeInt32(12345)            // sentinel after tagged fields

        val r = KafkaReadable(buf)
        r.skipTaggedFields()
        assertEquals(12345, r.readInt32())
    }
}

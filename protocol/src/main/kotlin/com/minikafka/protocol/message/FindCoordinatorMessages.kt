package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

/**
 * FindCoordinator request (API key 10) -- locates the group or transaction coordinator broker.
 *
 * The coordinator is determined by hashing the key into the `__consumer_offsets` (group)
 * or `__transaction_state` (transaction) internal topic partitions.
 *
 * - v1+: [keyType] distinguishes group (0) vs transaction (1) coordinators.
 * - v4+ (KIP-699): batched lookup with [coordinatorKeys] array replacing the single key,
 *   allowing multiple coordinators to be resolved in a single round-trip.
 */
data class FindCoordinatorRequest(
    val key: String,
    val keyType: Byte = 0,  // 0=group, 1=transaction
    val coordinatorKeys: List<String> = emptyList()  // v4+
) {
    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): FindCoordinatorRequest {
            val flexible = ApiKey.FIND_COORDINATOR.isFlexible(version)
            return if (version >= 4) {
                // v4+ (KIP-699): batched lookup -- CoordinatorKeys replaces single Key+KeyType
                val keyType = readable.readInt8()
                val count = readable.readCompactArrayLength()
                val keys = (0 until count).map { readable.readCompactString()!! }
                if (flexible) readable.skipTaggedFields()
                FindCoordinatorRequest(key = keys.firstOrNull() ?: "", keyType = keyType, coordinatorKeys = keys)
            } else {
                val key = readable.readString(flexible)!!
                val keyType = if (version >= 1) readable.readInt8() else 0
                if (flexible) readable.skipTaggedFields()
                FindCoordinatorRequest(key, keyType)
            }
        }
    }
}

/**
 * FindCoordinator response -- coordinator broker endpoint (or per-key entries in v4+).
 */
data class FindCoordinatorResponse(
    val throttleTimeMs: Int = 0,
    val errorCode: Short,
    val errorMessage: String? = null,
    val nodeId: Int,
    val host: String,
    val port: Int,
    val coordinatorKey: String = "",
    val coordinatorKeys: List<String> = emptyList()
) {
    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.FIND_COORDINATOR.isFlexible(version)
        if (version >= 4) {
            // v4+ (KIP-699): Coordinators array replaces flat fields
            writable.writeInt32(throttleTimeMs)
            // Write one coordinator entry per requested key
            val keys = if (coordinatorKeys.isNotEmpty()) coordinatorKeys else listOf(coordinatorKey)
            writable.writeCompactArrayLength(keys.size)
            for (key in keys) {
                writable.writeCompactString(key)  // Key (echoed back)
                writable.writeInt32(nodeId)
                writable.writeCompactString(host)
                writable.writeInt32(port)
                writable.writeInt16(errorCode)
                writable.writeCompactNullableString(errorMessage)
                writable.writeEmptyTaggedFields()  // coordinator tagged_fields
            }
            writable.writeEmptyTaggedFields()  // message tagged_fields
        } else {
            if (version >= 1) writable.writeInt32(throttleTimeMs)
            writable.writeInt16(errorCode)
            if (version >= 1) writable.writeNullableString(errorMessage, flexible)
            writable.writeInt32(nodeId)
            writable.writeString(host, flexible)
            writable.writeInt32(port)
            if (flexible) writable.writeEmptyTaggedFields()
        }
    }
}

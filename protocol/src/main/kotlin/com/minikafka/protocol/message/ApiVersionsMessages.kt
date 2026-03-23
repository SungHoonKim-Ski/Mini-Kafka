package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

/**
 * ApiVersions request (API key 18) -- the very first request every Kafka client sends.
 *
 * Negotiates the range of supported API versions between client and broker.
 * The broker must handle ANY version of this request gracefully: if the version
 * is unknown, the response is serialized in v0 format with UNSUPPORTED_VERSION error.
 *
 * v3+ (KIP-511): includes client software name and version for telemetry.
 */
data class ApiVersionsRequest(
    val clientSoftwareName: String? = null,
    val clientSoftwareVersion: String? = null
) {
    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): ApiVersionsRequest {
            return if (version >= 3) {
                // v3+ (KIP-511): client software name/version for telemetry
                val name = readable.readCompactString()
                val ver = readable.readCompactString()
                readable.skipTaggedFields()
                ApiVersionsRequest(name, ver)
            } else {
                ApiVersionsRequest()
            }
        }
    }
}

/**
 * ApiVersions response -- lists every API key the broker supports with min/max versions.
 *
 * Special error handling: when a client sends an unknown version, the broker
 * responds in v0 wire format with [errorCode] = UNSUPPORTED_VERSION so the
 * client can downgrade and retry.
 */
data class ApiVersionsResponse(
    val errorCode: Short,
    val apiKeys: List<ApiVersionEntry>,
    val throttleTimeMs: Int = 0
) {
    data class ApiVersionEntry(
        val apiKey: Short,
        val minVersion: Short,
        val maxVersion: Short
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        // v3+ is flexible (KIP-482), uses compact arrays and tagged fields
        val flexible = version >= 3
        writable.writeInt16(errorCode)

        writable.writeArrayLength(apiKeys.size, flexible)
        for (entry in apiKeys) {
            writable.writeInt16(entry.apiKey)
            writable.writeInt16(entry.minVersion)
            writable.writeInt16(entry.maxVersion)
            if (flexible) writable.writeEmptyTaggedFields()
        }

        if (version >= 1) {
            writable.writeInt32(throttleTimeMs)
        }

        if (flexible) writable.writeEmptyTaggedFields()
    }
}

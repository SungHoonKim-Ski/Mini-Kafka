package com.minikafka.protocol.header

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable

data class RequestHeader(
    val apiKey: Short,
    val apiVersion: Short,
    val correlationId: Int,
    val clientId: String?,
    val headerVersion: Short
) {
    val resolvedApiKey: ApiKey? get() = ApiKey.fromId(apiKey)

    val isFlexible: Boolean get() {
        val key = resolvedApiKey ?: return false
        return key.isFlexible(apiVersion)
    }

    companion object {
        /**
         * Parse request header. Called before we know the header version,
         * so we read apiKey + apiVersion first, derive header version, then parse the rest.
         */
        fun parse(readable: KafkaReadable): RequestHeader {
            val apiKey = readable.readInt16()
            val apiVersion = readable.readInt16()
            val correlationId = readable.readInt32()

            // Derive header version from apiKey + apiVersion
            val resolvedKey = ApiKey.fromId(apiKey)
            val headerVersion: Short = resolvedKey?.requestHeaderVersion(apiVersion) ?: 0

            // clientId ALWAYS uses legacy string (int16 prefix) regardless of header version.
            // Per Kafka protocol spec (RequestHeader.json): flexibleVersions="none" for ClientId.
            // This allows older brokers to parse the header even for ApiVersionsRequest from newer clients.
            val clientId = if (headerVersion >= 1) {
                readable.readString()  // legacy int16-prefixed string, even in header v2
            } else {
                null  // header v0 has no clientId
            }

            // Only header v2 has tagged fields
            if (headerVersion >= 2) {
                readable.skipTaggedFields()
            }

            return RequestHeader(
                apiKey = apiKey,
                apiVersion = apiVersion,
                correlationId = correlationId,
                clientId = clientId,
                headerVersion = headerVersion
            )
        }
    }
}

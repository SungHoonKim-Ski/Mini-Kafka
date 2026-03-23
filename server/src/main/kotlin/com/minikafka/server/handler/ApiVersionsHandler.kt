package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.ApiVersionsResponse
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext

class ApiVersionsHandler : RequestHandler {

    override val apiKey: ApiKey = ApiKey.API_VERSIONS

    private val supportedApiKeys: List<ApiVersionsResponse.ApiVersionEntry> = ApiKey.entries.map { key ->
        ApiVersionsResponse.ApiVersionEntry(
            apiKey = key.id,
            minVersion = key.minVersion,
            maxVersion = key.maxVersion
        )
    }

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion

        // If the requested version is unsupported, respond with v0 format + error code 35
        val (responseVersion, errorCode) = if (!ApiKey.API_VERSIONS.isVersionSupported(version)) {
            0.toShort() to ErrorCode.UNSUPPORTED_VERSION.code
        } else {
            version to ErrorCode.NONE.code
        }

        val responseHeaderVersion = ApiKey.API_VERSIONS.responseHeaderVersion(responseVersion)

        val response = ApiVersionsResponse(
            errorCode = errorCode,
            apiKeys = if (errorCode == ErrorCode.NONE.code) supportedApiKeys else emptyList()
        )

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, responseVersion)
        }
    }
}

package com.minikafka.server.handler

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.server.network.KafkaRequest
import com.minikafka.server.network.KafkaResponse
import com.minikafka.server.network.RequestContext
import io.netty.buffer.Unpooled
import org.slf4j.LoggerFactory

class RequestRouter {

    private val logger = LoggerFactory.getLogger(RequestRouter::class.java)
    private val handlers = mutableMapOf<Short, RequestHandler>()

    fun register(handler: RequestHandler) {
        handlers[handler.apiKey.id] = handler
    }

    fun route(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val apiKey = ApiKey.fromId(header.apiKey)

        if (apiKey == null) {
            logger.warn("Unknown API key: {}", header.apiKey)
            return buildErrorResponse(
                correlationId = header.correlationId,
                headerVersion = 0,
                errorCode = ErrorCode.INVALID_REQUEST.code
            )
        }

        if (!apiKey.isVersionSupported(header.apiVersion)) {
            logger.warn("Unsupported version {} for API key {}", header.apiVersion, apiKey)
            val responseHeaderVersion = apiKey.responseHeaderVersion(header.apiVersion)
            return buildErrorResponse(
                correlationId = header.correlationId,
                headerVersion = responseHeaderVersion,
                errorCode = ErrorCode.UNSUPPORTED_VERSION.code
            )
        }

        val handler = handlers[header.apiKey]
        if (handler == null) {
            logger.warn("No handler registered for API key: {}", apiKey)
            val responseHeaderVersion = apiKey.responseHeaderVersion(header.apiVersion)
            return buildErrorResponse(
                correlationId = header.correlationId,
                headerVersion = responseHeaderVersion,
                errorCode = ErrorCode.UNSUPPORTED_VERSION.code
            )
        }

        logger.debug("Routing apiKey={} version={} correlationId={} clientId={}", apiKey, header.apiVersion, header.correlationId, header.clientId)
        return try {
            handler.handle(request, ctx)
        } catch (e: Exception) {
            logger.error("Error handling request for API key {}", apiKey, e)
            val responseHeaderVersion = apiKey.responseHeaderVersion(header.apiVersion)
            buildErrorResponse(
                correlationId = header.correlationId,
                headerVersion = responseHeaderVersion,
                errorCode = ErrorCode.UNKNOWN_SERVER_ERROR.code
            )
        }
    }

    private fun buildErrorResponse(correlationId: Int, headerVersion: Short, errorCode: Short): KafkaResponse {
        val buf = Unpooled.buffer(2)
        buf.writeShort(errorCode.toInt())
        return KafkaResponse(correlationId = correlationId, headerVersion = headerVersion, body = buf)
    }
}

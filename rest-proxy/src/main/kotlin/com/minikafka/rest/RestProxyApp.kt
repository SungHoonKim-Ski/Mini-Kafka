package com.minikafka.rest

import com.fasterxml.jackson.databind.SerializationFeature
import io.ktor.http.*
import io.ktor.serialization.jackson.*
import io.ktor.server.application.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.server.plugins.cors.routing.*
import io.ktor.server.plugins.statuspages.*
import io.ktor.server.plugins.swagger.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException

/**
 * Ktor 애플리케이션 모듈 설정.
 *
 * Mini-Kafka REST Proxy의 핵심 모듈로, 다음을 구성합니다:
 * - **ContentNegotiation**: Jackson을 사용한 JSON 직렬화/역직렬화
 * - **CORS**: 모든 호스트에서의 Cross-Origin 요청 허용
 * - **StatusPages**: 예외를 적절한 HTTP 상태 코드와 에러 응답으로 변환
 * - **Swagger UI**: `/swagger` 경로에서 OpenAPI 문서를 대화형으로 탐색
 * - **Routes**: 브로커 정보, 토픽 관리, 메시지 생산/소비 등 REST 엔드포인트
 *
 * @param kafkaClientManager Kafka 브로커와 통신하는 클라이언트 매니저
 * @param brokerPort Kafka 프로토콜 포트 번호
 * @param httpPort HTTP REST 프록시 포트 번호
 * @param startTimeMs 브로커 시작 시각 (epoch ms), 가동 시간 계산에 사용
 */
fun Application.restProxyModule(kafkaClientManager: KafkaClientManager, brokerPort: Int, httpPort: Int, startTimeMs: Long) {
    install(ContentNegotiation) {
        jackson {
            enable(SerializationFeature.INDENT_OUTPUT)
        }
    }

    install(CORS) {
        anyHost()
        allowMethod(HttpMethod.Get)
        allowMethod(HttpMethod.Post)
        allowMethod(HttpMethod.Delete)
        allowMethod(HttpMethod.Put)
        allowHeader(HttpHeaders.ContentType)
        allowHeader(HttpHeaders.Authorization)
    }

    install(StatusPages) {
        exception<TopicNotFoundException> { call, cause ->
            call.respond(
                HttpStatusCode.NotFound,
                ErrorResponse("not_found", cause.message ?: "Topic not found")
            )
        }
        exception<UnknownTopicOrPartitionException> { call, cause ->
            call.respond(
                HttpStatusCode.NotFound,
                ErrorResponse("not_found", cause.message ?: "Topic or partition not found")
            )
        }
        exception<IllegalArgumentException> { call, cause ->
            call.respond(
                HttpStatusCode.BadRequest,
                ErrorResponse("bad_request", cause.message ?: "Bad request")
            )
        }
        exception<Throwable> { call, cause ->
            call.respond(
                HttpStatusCode.InternalServerError,
                ErrorResponse("internal_error", cause.message ?: "Internal server error")
            )
        }
    }

    routing {
        swaggerUI(path = "swagger", swaggerFile = "openapi/documentation.yaml") {
            version = "5.17.14"
        }
    }

    configureRoutes(kafkaClientManager, brokerPort, httpPort, startTimeMs)
}

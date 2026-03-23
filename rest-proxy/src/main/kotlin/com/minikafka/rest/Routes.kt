package com.minikafka.rest

import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*

/**
 * REST API 라우트 설정.
 *
 * Mini-Kafka 브로커의 모든 HTTP 엔드포인트를 정의합니다.
 * 각 엔드포인트는 [KafkaClientManager]를 통해 실제 Kafka 프로토콜(AdminClient, Producer, Consumer)과 통신합니다.
 *
 * @param kafka Kafka 클라이언트 매니저 (AdminClient, Producer, Consumer 래퍼)
 * @param brokerPort Kafka 프로토콜 포트, 브로커 정보 응답에 포함
 * @param httpPort HTTP REST 프록시 포트, 브로커 정보 응답에 포함
 * @param startTimeMs 브로커 시작 시각 (epoch ms), 가동 시간 계산에 사용
 */
fun Application.configureRoutes(
    kafka: KafkaClientManager,
    brokerPort: Int,
    httpPort: Int,
    startTimeMs: Long
) {
    routing {
        // ── Broker 정보 ──

        /**
         * GET /
         * 브로커 이름, 버전, 상태, 포트, 가동 시간 등 기본 정보를 반환합니다.
         */
        get("/") {
            val uptimeMs = System.currentTimeMillis() - startTimeMs
            call.respond(
                BrokerInfo(
                    name = "mini-kafka",
                    version = "0.1.0",
                    status = "running",
                    kafkaPort = brokerPort,
                    httpPort = httpPort,
                    uptimeMs = uptimeMs
                )
            )
        }

        /**
         * GET /health
         * 헬스체크 엔드포인트. 로드밸런서나 모니터링 도구에서 사용합니다.
         * 브로커가 HTTP 요청을 처리할 수 있으면 {"status": "ok"}를 반환합니다.
         */
        get("/health") {
            call.respond(HealthResponse(status = "ok"))
        }

        // ── Topics ──

        /**
         * GET /topics
         * 브로커에 존재하는 모든 토픽의 이름을 알파벳 순으로 반환합니다.
         * 내부적으로 AdminClient.listTopics()를 호출합니다.
         */
        get("/topics") {
            val topics = kafka.listTopics()
            call.respond(topics.sorted())
        }

        /**
         * POST /topics
         * 새 토픽을 생성합니다.
         * 요청 본문의 [CreateTopicRequest]에서 이름과 파티션 수를 받습니다.
         * 내부적으로 AdminClient.createTopics()를 호출하며, replication factor는 1로 고정됩니다.
         *
         * 에러 케이스:
         * - 이름이 빈 문자열: 400 Bad Request
         * - 파티션 수 < 1: 400 Bad Request
         * - 이미 존재하는 토픽: 500 Internal Error (Kafka TopicExistsException)
         */
        post("/topics") {
            val request = call.receive<CreateTopicRequest>()
            if (request.name.isBlank()) {
                throw IllegalArgumentException("Topic name must not be blank")
            }
            if (request.partitions < 1) {
                throw IllegalArgumentException("Partitions must be at least 1")
            }
            val topicInfo = kafka.createTopic(request.name, request.partitions)
            call.respond(HttpStatusCode.Created, topicInfo)
        }

        /**
         * GET /topics/{topic}
         * 토픽의 상세 정보(파티션 수, 각 파티션의 리더/오프셋)를 반환합니다.
         * 내부적으로 AdminClient.describeTopics()와 AdminClient.listOffsets()를 호출합니다.
         *
         * 에러 케이스:
         * - 토픽이 존재하지 않음: 404 Not Found
         */
        get("/topics/{topic}") {
            val topic = call.parameters["topic"]
                ?: throw IllegalArgumentException("Topic name is required")
            val topicInfo = kafka.describeTopic(topic)
            call.respond(topicInfo)
        }

        /**
         * DELETE /topics/{topic}
         * 토픽과 해당 데이터를 삭제합니다. 복구할 수 없습니다.
         * 내부적으로 AdminClient.deleteTopics()를 호출합니다.
         *
         * 에러 케이스:
         * - 토픽이 존재하지 않음: 404 Not Found
         */
        delete("/topics/{topic}") {
            val topic = call.parameters["topic"]
                ?: throw IllegalArgumentException("Topic name is required")
            kafka.deleteTopic(topic)
            call.respond(HttpStatusCode.NoContent)
        }

        // ── Messages ──

        /**
         * POST /topics/{topic}/messages
         * 지정한 토픽에 메시지를 전송합니다 (Produce).
         * 요청 본문의 [ProduceMessageRequest]에서 key, value, partition을 받습니다.
         * 내부적으로 KafkaProducer.send()를 사용하며, acks=1 설정으로 리더 확인 후 응답합니다.
         *
         * 에러 케이스:
         * - 메시지 값이 빈 문자열: 400 Bad Request
         * - 토픽이 존재하지 않음: 404 Not Found
         */
        post("/topics/{topic}/messages") {
            val topic = call.parameters["topic"]
                ?: throw IllegalArgumentException("Topic name is required")
            val request = call.receive<ProduceMessageRequest>()
            if (request.value.isEmpty()) {
                throw IllegalArgumentException("Message value must not be empty")
            }
            val result = kafka.produce(topic, request.key, request.value, request.partition)
            call.respond(HttpStatusCode.Created, result)
        }

        /**
         * GET /topics/{topic}/messages
         * 지정한 토픽에서 메시지를 읽습니다 (Consume).
         * 컨슈머 그룹 없이 assign+seek 방식으로 직접 읽기를 수행합니다.
         * 매 요청마다 임시 KafkaConsumer를 생성하고, 응답 후 즉시 닫습니다.
         *
         * 쿼리 파라미터:
         * - partition: 읽을 파티션 번호 (생략 시 모든 파티션)
         * - offset: 시작 오프셋 (생략 시 파티션 처음부터)
         * - limit: 최대 메시지 수 (기본값 10)
         * - timeout: 최대 대기 시간 ms (기본값 5000)
         *
         * 에러 케이스:
         * - 토픽이 존재하지 않음: 404 Not Found
         */
        get("/topics/{topic}/messages") {
            val topic = call.parameters["topic"]
                ?: throw IllegalArgumentException("Topic name is required")
            val partition = call.request.queryParameters["partition"]?.toIntOrNull()
            val offset = call.request.queryParameters["offset"]?.toLongOrNull()
            val limit = call.request.queryParameters["limit"]?.toIntOrNull() ?: 10
            val timeout = call.request.queryParameters["timeout"]?.toLongOrNull() ?: 5000

            val records = kafka.consume(topic, partition, offset, limit, timeout)
            call.respond(records)
        }

        // ── Consumer Groups ──

        /**
         * GET /groups
         * 컨슈머 그룹 목록을 반환합니다.
         * 현재는 스텁 구현으로, 항상 빈 배열을 반환합니다.
         */
        get("/groups") {
            call.respond(emptyList<String>())
        }
    }
}

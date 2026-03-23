package com.minikafka.rest

// ── Request DTOs ──

/**
 * 토픽 생성 요청 DTO.
 *
 * `POST /topics` 요청 본문으로 사용됩니다.
 *
 * @property name 생성할 토픽 이름. 빈 문자열이면 400 에러를 반환합니다.
 * @property partitions 파티션 수. 1 이상이어야 하며, 기본값은 1입니다.
 */
data class CreateTopicRequest(val name: String = "", val partitions: Int = 1)

/**
 * 메시지 생산 요청 DTO.
 *
 * `POST /topics/{topic}/messages` 요청 본문으로 사용됩니다.
 *
 * @property key 메시지 키. 같은 키의 메시지는 항상 같은 파티션에 기록됩니다. null이면 라운드로빈 배분됩니다.
 * @property value 메시지 값(본문). 빈 문자열은 허용되지 않습니다.
 * @property partition 대상 파티션 번호. null이면 키 해시 또는 라운드로빈으로 결정됩니다.
 */
data class ProduceMessageRequest(val key: String? = null, val value: String = "", val partition: Int? = null)

// ── Response DTOs ──

/**
 * 토픽 상세 정보 응답 DTO.
 *
 * `GET /topics/{topic}` 및 `POST /topics` 응답으로 사용됩니다.
 *
 * @property name 토픽 이름
 * @property partitions 파티션 수
 * @property partitionDetails 각 파티션의 리더, 시작/끝 오프셋 등 상세 정보
 */
data class TopicInfo(val name: String, val partitions: Int, val partitionDetails: List<PartitionDetail>)

/**
 * 파티션 상세 정보.
 *
 * [TopicInfo.partitionDetails] 내부에 포함됩니다.
 *
 * @property partition 파티션 번호
 * @property leader 리더 브로커 ID
 * @property startOffset 시작 오프셋 (가장 오래된 메시지 위치)
 * @property endOffset 끝 오프셋 (다음 메시지가 기록될 위치)
 */
data class PartitionDetail(val partition: Int, val leader: Int, val startOffset: Long, val endOffset: Long)

/**
 * 메시지 생산 결과 응답 DTO.
 *
 * `POST /topics/{topic}/messages` 성공 시 반환됩니다.
 *
 * @property topic 메시지가 기록된 토픽
 * @property partition 메시지가 기록된 파티션 번호
 * @property offset 메시지에 부여된 오프셋
 * @property timestamp 브로커가 기록한 타임스탬프 (epoch ms)
 */
data class ProduceResult(val topic: String, val partition: Int, val offset: Long, val timestamp: Long)

/**
 * 소비된 메시지 레코드 DTO.
 *
 * `GET /topics/{topic}/messages` 응답의 배열 요소로 사용됩니다.
 *
 * @property topic 메시지가 속한 토픽
 * @property partition 메시지가 속한 파티션 번호
 * @property offset 메시지의 오프셋
 * @property key 메시지 키 (없을 수 있음)
 * @property value 메시지 값(본문)
 * @property timestamp 메시지 타임스탬프 (epoch ms)
 */
data class ConsumeRecord(
    val topic: String,
    val partition: Int,
    val offset: Long,
    val key: String?,
    val value: String,
    val timestamp: Long
)

/**
 * 브로커 정보 응답 DTO.
 *
 * `GET /` 응답으로 사용됩니다.
 *
 * @property name 브로커 이름 (항상 "mini-kafka")
 * @property version 브로커 버전
 * @property status 브로커 상태 ("running")
 * @property kafkaPort Kafka 프로토콜 포트
 * @property httpPort HTTP REST 프록시 포트
 * @property uptimeMs 브로커 가동 시간 (밀리초)
 */
data class BrokerInfo(
    val name: String,
    val version: String,
    val status: String,
    val kafkaPort: Int,
    val httpPort: Int,
    val uptimeMs: Long = 0
)

/**
 * 에러 응답 DTO.
 *
 * 모든 에러 상황(400, 404, 500)에서 공통으로 사용됩니다.
 *
 * @property error 에러 코드 (예: "not_found", "bad_request", "internal_error")
 * @property message 사람이 읽을 수 있는 에러 설명
 */
data class ErrorResponse(val error: String, val message: String)

/**
 * 헬스체크 응답 DTO.
 *
 * `GET /health` 응답으로 사용됩니다.
 *
 * @property status 헬스 상태. 정상이면 "ok"를 반환합니다.
 */
data class HealthResponse(val status: String)

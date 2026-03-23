# API 버전 협상 (ApiVersions Flow)

## 개요 (Overview)

ApiVersions는 클라이언트가 브로커에 처음 연결할 때 호출하는 특수 API입니다. 브로커가 지원하는 모든 API와 그 버전 범위를 클라이언트에게 알려줍니다. 이를 통해 클라이언트는 호환 가능한 API 버전을 선택할 수 있습니다.

## API 버전 협상 흐름 (Version Negotiation Flow)

```mermaid
sequenceDiagram
    participant Client
    participant Broker

    Client->>Broker: ApiVersions v3 request
    Note over Client,Broker: Header v2 (flexible)
    activate Broker
    Broker->>Broker: Parse header v2<br/>(apiKey=18, apiVersion=3)
    Broker->>Broker: Check if v3 supported<br/>(minVersion <= 3 <= maxVersion)
    Broker->>Broker: responseVersion = 3<br/>errorCode = 0 (NONE)
    alt Unsupported version
        Broker->>Broker: responseVersion = 0<br/>errorCode = 35 (UNSUPPORTED_VERSION)
        Broker->>Client: v0 format response<br/>+ error code
    else Supported version
        Broker->>Client: v3 format response<br/>+ list of supported APIs
        Note over Client,Broker: [ApiVersionEntry, ...]<br/>apiKey, minVersion, maxVersion
    end
    deactivate Broker
    Client->>Client: Parse supported versions<br/>from response
    Note over Client: Client now knows what<br/>APIs and versions to use
```

## ApiVersions 응답 구조 (Response Structure)

```
ApiVersionsResponse v3:
├── errorCode: int16
├── apiKeys: array[ApiVersionEntry]
│   ├── apiKey: int16
│   ├── minVersion: int16
│   └── maxVersion: int16
└── throttleTimeMs: int32 (v1+)
```

**에러 코드:**
- `0` (NONE) - 성공, 모든 지원 API 반환
- `35` (UNSUPPORTED_VERSION) - 요청한 버전 미지원, 빈 API 목록 반환

## 구현 상세 (Implementation Details)

### ApiVersionsHandler
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/ApiVersionsHandler.kt`

```kotlin
override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
    val version = header.apiVersion

    // 요청한 버전이 지원되는지 확인
    val (responseVersion, errorCode) =
        if (!ApiKey.API_VERSIONS.isVersionSupported(version)) {
            0 to ErrorCode.UNSUPPORTED_VERSION.code  // 35
        } else {
            version to ErrorCode.NONE.code  // 0
        }

    val response = ApiVersionsResponse(
        errorCode = errorCode,
        apiKeys = if (errorCode == 0) supportedApiKeys else emptyList()
    )

    return buildResponse(header.correlationId, responseVersion) { ... }
}
```

**supportedApiKeys:**
- `ApiKey.entries`의 모든 API에 대해 (minVersion, maxVersion) 튜플 생성
- 현재 지원되는 모든 API: METADATA, FETCH, PRODUCE, LIST_OFFSETS, FIND_COORDINATOR, JOIN_GROUP, SYNC_GROUP, HEARTBEAT, LEAVE_GROUP, OFFSET_COMMIT, OFFSET_FETCH, CREATE_TOPICS, DELETE_TOPICS 등

## 버전 협상 로직 (Version Negotiation Logic)

1. **클라이언트 요청 수신:**
   - ApiVersions request (임의의 버전)
   - Header v2 (flexible)로 파싱

2. **브로커 검증:**
   - `ApiKey.API_VERSIONS.isVersionSupported(requestedVersion)` 호출
   - Min/Max 범위 확인

3. **응답 버전 결정:**
   - 지원됨: `responseVersion = requestedVersion`
   - 미지원: `responseVersion = 0` (가장 기본 형식)

4. **응답 생성:**
   - 지원됨: 전체 API 목록 포함
   - 미지원: 빈 목록 + 에러 코드 35

## 특이사항 (Remarks)

- ApiVersions는 호환성 보장 API로, 가장 먼저 호출되는 요청입니다.
- 버전 미지원 시에도 v0 형식의 응답을 반환하므로, 클라이언트는 항상 에러 코드를 읽을 수 있습니다.
- Header v2는 flexible 형식을 사용하지만, clientId는 항상 legacy string입니다.

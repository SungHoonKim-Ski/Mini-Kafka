# Mini-Kafka 아키텍처 개요

## 1. 프로젝트 개요

### Mini-Kafka란?

Mini-Kafka는 Kafka wire protocol과 호환되는 **단일 브로커 메시지 큐** 구현입니다. 실제 Kafka 클라이언트를 그대로 사용하면서도 가볍고 이해하기 쉬운 아키텍처로 설계되었습니다.

**목적:**
- Kafka wire protocol의 이해를 돕기 위한 교육용 구현
- 단일 브로커 환경에서 메시지 생산(Produce), 소비(Consume), 컨슈머 그룹 관리
- Kafka 클라이언트 3.0~3.7 버전과의 호환성

**기술 스택:**
- **언어:** Kotlin (JDK 21)
- **네트워크:** Netty (비동기 I/O)
- **빌드:** Gradle
- **로깅:** SLF4J + Logback
- **테스트:** JUnit 5, Kafka 클라이언트 라이브러리

**지원 Kafka 클라이언트:**
- 3.0, 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 3.7 (및 그 이상의 역호환 클라이언트)

---

## 2. 전체 아키텍처 다이어그램

```mermaid
graph TB
    subgraph "클라이언트 레이어"
        Client["Kafka 클라이언트<br/>(KafkaProducer/Consumer)"]
    end

    subgraph "네트워크 레이어"
        TCP["TCP 연결"]
        Decoder["LengthFieldBasedFrameDecoder<br/>(길이 4바이트)"]
        ReqDec["KafkaRequestDecoder<br/>(프로토콜 해석)"]
        ReqHandler["KafkaRequestHandler<br/>(비동기 처리)"]
        RespEnc["KafkaResponseEncoder<br/>(응답 직렬화)"]
    end

    subgraph "요청 라우팅"
        Router["RequestRouter<br/>(API key → handler)"]
    end

    subgraph "핸들러 레이어"
        Core["Core Handlers<br/>• ApiVersions<br/>• Metadata"]
        Data["Data Path Handlers<br/>• Produce<br/>• Fetch<br/>• ListOffsets"]
        Group["Consumer Group Handlers<br/>• FindCoordinator<br/>• JoinGroup<br/>• SyncGroup<br/>• Heartbeat<br/>• LeaveGroup<br/>• OffsetCommit<br/>• OffsetFetch"]
        Admin["Admin Handlers<br/>• CreateTopics<br/>• DeleteTopics"]
    end

    subgraph "스토리지 엔진"
        TM["TopicManager<br/>(in-memory registry)"]
        LM["LogManager<br/>(per-partition logs)"]
        Log["Log<br/>(여러 LogSegment 관리)"]
        Seg["LogSegment<br/>(.log, .index, .timeindex)"]
        Index["OffsetIndex<br/>(이진 탐색)"]
        TimeIndex["TimeIndex<br/>(타임스탬프 조회)"]
    end

    subgraph "컨슈머 그룹 코디네이터"
        GC["GroupCoordinator<br/>(상태 머신 + 지연응답)"]
        GM["GroupMetadata<br/>(그룹 상태 저장)"]
    end

    Client -->|TCP| TCP
    TCP -->|raw bytes| Decoder
    Decoder -->|frame| ReqDec
    ReqDec -->|KafkaRequest| ReqHandler
    ReqHandler -->|dispatch| Router
    Router -->|route| Core
    Router -->|route| Data
    Router -->|route| Group
    Router -->|route| Admin

    Core -->|metadata| TM
    Data -->|append/read| LM
    Group -->|offset| GC
    Admin -->|create/delete| TM

    LM -->|getOrCreateLog| Log
    Log -->|segment| Seg
    Seg -->|lookup| Index
    Seg -->|lookup| TimeIndex

    GC -->|state| GM

    ReqHandler -->|CompletableFuture| RespEnc
    RespEnc -->|encoded bytes| TCP
```

**주요 흐름:**
1. 클라이언트가 TCP로 Kafka 프로토콜 요청 전송
2. Netty 파이프라인: 프레임 분해 → 요청 디코딩 → 비동기 핸들링
3. RequestRouter가 API key에 따라 적절한 핸들러로 라우팅
4. 각 핸들러가 TopicManager, LogManager, GroupCoordinator와 상호작용
5. 응답을 인코딩하여 클라이언트에 반환

---

## 3. 모듈 구조

```mermaid
graph LR
    subgraph "의존성"
        KB["netty-buffer"]
        KA["netty-all"]
        KC["kafka-clients"]
        Kotlin["kotlin-stdlib"]
    end

    subgraph "모듈"
        Protocol["protocol<br/>Wire format<br/>Codec"]
        Storage["storage<br/>LogManager<br/>LogSegment<br/>Index"]
        Server["server<br/>Handlers<br/>Coordinator<br/>TopicManager"]
        App["app<br/>CLI Entry"]
        Test["test<br/>Integration<br/>Unit tests"]
    end

    KB --> Protocol
    Protocol --> Storage
    Storage --> Server
    KA --> Server
    Kotlin --> Server
    Server --> App
    Protocol --> Test
    Storage --> Test
    Server --> Test
    KC --> Test
```

**모듈 책임:**

| 모듈 | 책임 |
|-----|------|
| **protocol** | Kafka wire format 인코딩/디코딩, ApiKey enum, 헤더 파싱 |
| **storage** | 파티션 로그 관리, 세그먼트 파일 I/O, 오프셋 인덱싱 |
| **server** | 요청 라우팅, 15개 핸들러, 컨슈머 그룹 코디네이터 |
| **app** | CLI 엔트리포인트, 브로커 시작/종료 |
| **test** | 통합 테스트, 프로토콜 테스트, 스토리지 테스트 |

---

## 4. 핵심 컴포넌트 상세

### 4.1 프로토콜 레이어 (protocol/)

**Wire Format 버전 지원:**

Kafka 프로토콜은 두 가지 인코딩 방식을 지원합니다.

- **Legacy (v0~flexible 이전):** 고정 너비 접두사 (int16 문자열, int32 바이트배열)
- **Flexible (KIP-482):** Varint 접두사 + Tagged Fields

**Header Versioning 전략:**

| 헤더 버전 | 사용 시기 | 특징 |
|----------|---------|------|
| v0 | 매우 구형 API | clientId 없음 (ControlledShutdown만) |
| v1 | Legacy API (flexible 전) | clientId 포함 (legacy 문자열) |
| v2 | Flexible API | clientId (legacy) + tagged fields |

**ApiKey 정의 (16개 API):**

```
PRODUCE(0, 3-9, flexible: v9)
FETCH(1, 4-12, flexible: v12)
LIST_OFFSETS(2, 1-7, flexible: v6)
METADATA(3, 1-12, flexible: v9)
OFFSET_COMMIT(8, 2-8, flexible: v8)
OFFSET_FETCH(9, 1-8, flexible: v6)
FIND_COORDINATOR(10, 0-4, flexible: v3)
JOIN_GROUP(11, 0-7, flexible: v6)
HEARTBEAT(12, 0-4, flexible: v4)
LEAVE_GROUP(13, 0-4, flexible: v4)
SYNC_GROUP(14, 0-5, flexible: v4)
DESCRIBE_GROUPS(15, 0-5, flexible: v5)
LIST_GROUPS(16, 0-4, flexible: v3)
API_VERSIONS(18, 0-3, flexible: v3)
CREATE_TOPICS(19, 2-7, flexible: v5)
DELETE_TOPICS(20, 1-6, flexible: v4)
```

**KafkaReadable 유틸리티:**

프로토콜 디코딩을 위한 Netty ByteBuf 래퍼:
- `readString()`, `readCompactString()` (legacy vs flexible)
- `readBytes()`, `readCompactBytes()`
- `readVarint()`, `readUnsignedVarint()`, `readVarlong()` (Varint 해석)
- `readTaggedFields()` (flexible 헤더의 태그 필드)
- `readArrayLength(flexible)` (유연한 배열 길이 읽기)

---

### 4.2 네트워크 레이어 (server/network/)

**Netty 파이프라인 구성:**

```
socket
  ↓
[LengthFieldBasedFrameDecoder]  ← 4바이트 길이 접두사, 최대 100MB
  ↓ (frame = length prefix 제거)
[KafkaRequestDecoder]            ← 프로토콜 디코딩 → KafkaRequest
  ↓
[KafkaRequestHandler]            ← RequestRouter 호출, 비동기 처리
  ↓ (CompletableFuture)
[KafkaResponseEncoder]           ← 응답 직렬화 → 길이 접두사 추가
  ↓
socket (응답 전송)
```

**Request/Response 라이프사이클:**

1. **Request 수신:**
   - LengthFieldBasedFrameDecoder가 4바이트 길이 필드로 프레임 분해
   - KafkaRequestDecoder가 프레임을 KafkaRequest(header + body ByteBuf)로 변환
   - RequestHeader(apiKey, apiVersion, correlationId, clientId) 추출

2. **Request 처리:**
   - KafkaRequestHandler가 RequestRouter에 요청 전달
   - Router가 API key에 따라 handler 선택
   - **동기 핸들러:** 즉시 KafkaResponse 반환
   - **비동기 핸들러:** CompletableFuture 반환, Netty는 complete 대기

3. **Response 전송:**
   - KafkaResponseEncoder가 KafkaResponse를 직렬화
   - 4바이트 길이 접두사 추가 후 클라이언트로 전송

**비동기 핸들러 지원:**

```kotlin
interface RequestHandler {
    fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse
}

interface AsyncRequestHandler : RequestHandler {
    override fun handle(...) = handleAsync(...).get()  // blocking
    fun handleAsync(...): CompletableFuture<KafkaResponse>
}
```

비동기 핸들러들:
- FetchHandler (long-poll fetch 대기)
- JoinGroupHandler (모든 멤버 도착 대기)
- SyncGroupHandler (리더 할당 전송 대기)

---

### 4.3 스토리지 엔진 (storage/)

**디렉토리 레이아웃:**

```
/tmp/mini-kafka-logs
├── my-topic-0/                    (파티션 디렉토리)
│   ├── 00000000000000000000.log   (세그먼트 로그)
│   ├── 00000000000000000000.index (오프셋 인덱스)
│   ├── 00000000000000000000.timeindex (타임스탬프 인덱스)
│   ├── 00000000100000000000.log   (다음 세그먼트)
│   └── ...
└── other-topic-1/
    └── ...
```

세그먼트 파일 명명: baseOffset을 20자리 0-패딩한 10진수

**Segment 파일 구조:**

각 세그먼트는 하나 이상의 RecordBatch를 포함합니다.

```
.log 파일 (raw bytes):
[RecordBatch 1][RecordBatch 2][...]

.index 파일 (오프셋 인덱스):
[entry1: relativeOffset(int32) + position(int32)]
[entry2: relativeOffset(int32) + position(int32)]
...
(8 바이트 per entry, 스파스 인덱스)

.timeindex 파일 (타임스탬프 인덱스):
[entry1: timestamp(int64) + offset(int64)]
[entry2: timestamp(int64) + offset(int64)]
...
(16 바이트 per entry)
```

**RecordBatch 헤더 레이아웃 (61 바이트):**

| 오프셋 | 크기 | 필드 | 설명 |
|-------|------|------|------|
| 0-7 | 8 | BaseOffset | 배치의 첫 로직 오프셋 (disk에 쓰기 전 재설정됨) |
| 8-11 | 4 | BatchLength | 이 필드 이후의 바이트 수 |
| 12-15 | 4 | PartitionLeaderEpoch | 현재는 0 |
| 16 | 1 | Magic | 0x02 (v2) |
| 17-20 | 4 | CRC | bytes 21+ 대한 체크섬 (BaseOffset 변경 안 함!) |
| 21-22 | 2 | Attributes | 압축, 타임스탬프 타입 등 |
| 23-26 | 4 | LastOffsetDelta | 배치 내 마지막 메시지의 offset 델타 |
| 27-34 | 8 | FirstTimestamp | 첫 메시지 타임스탐프 |
| 35-42 | 8 | MaxTimestamp | 최대 타임스탬프 |
| 43-50 | 8 | ProducerId | 트랜잭션 ID (현재 미사용) |
| 51-52 | 2 | ProducerEpoch | 트랜잭션 epoch (현재 미사용) |
| 53-56 | 4 | BaseSequence | 시작 시퀀스 (현재 미사용) |
| 57-60 | 4 | RecordCount | 배치 내 레코드 개수 |
| 61+ | 가변 | Records | 개별 메시지들 |

**쓰기 경로 (Write Path):**

1. **오프셋 할당:** 다음 사용 가능한 offset 결정 (`nextOffset`)
2. **BaseOffset 재설정:** 할당된 offset을 배치 헤더[0-7]에 쓰기 (CRC는 bytes 21+만 커버하므로 안전)
3. **Active segment에 append:** 세그먼트 파일의 끝에 추가
4. **Index 업데이트:** `indexIntervalBytes` 간격마다 (offset, position) 엔트리 추가
5. **Segment rolling:** 활성 세그먼트가 `segmentBytes` 초과하면 새 세그먼트 생성

```kotlin
fun append(records: ByteArray): Long {
    val assignedBase = nextOffset
    RecordBatch.writeBaseOffset(records, 0, assignedBase)

    if (activeSegment().sizeInBytes() + records.size > config.segmentBytes) {
        rollSegment(assignedBase + lastOffsetDelta + 1)
    }
    activeSegment().append(records, assignedBase, lastOffset, maxTimestamp)
    nextOffset = lastOffset + 1
    return assignedBase
}
```

**읽기 경로 (Read Path):**

1. **Offset Index 조회:** OffsetIndex.lookup(fetchOffset) → 가까운 파일 위치
2. **Forward scan:** 인덱스 위치부터 배치 헤더 스캔, BaseOffset >= fetchOffset인 배치 찾기
3. **Batch read:** 찾은 위치부터 maxBytes까지 읽기
4. **Response 구성:** 배치들을 FetchDataInfo(records, baseOffset, lastOffset)에 패킹

```kotlin
fun read(fetchOffset: Long, maxBytes: Int): FetchDataInfo? {
    val entry = offsetIndex.lookup(fetchOffset)  // O(log n)
    var scanPos = entry?.position?.toLong() ?: 0L
    // Forward scan for first batch with baseOffset >= fetchOffset
    // Read up to maxBytes and return FetchDataInfo
}
```

**주요 개념:**

| 용어 | 설명 |
|-----|------|
| **LEO (Log End Offset)** | 다음 쓰기될 offset (= nextOffset) |
| **Log Start Offset** | 가장 오래된 세그먼트의 baseOffset |
| **High Watermark** | 구현되지 않음 (단일 브로커이므로 항상 LEO) |
| **Segment Rolling** | Active segment가 크기 초과 시 새 segment 생성 |

---

### 4.4 핸들러 레이어 (server/handler/)

**RequestRouter:**

API key를 기반으로 요청을 적절한 핸들러로 라우팅합니다.

```kotlin
class RequestRouter {
    private val handlers = mutableMapOf<Short, RequestHandler>()

    fun route(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val apiKey = ApiKey.fromId(request.header.apiKey)

        // 1. API key 검증
        if (apiKey == null) return errorResponse(INVALID_REQUEST)

        // 2. 버전 검증
        if (!apiKey.isVersionSupported(request.header.apiVersion))
            return errorResponse(UNSUPPORTED_VERSION)

        // 3. 핸들러 디스패치
        val handler = handlers[request.header.apiKey]
        return handler?.handle(request, ctx) ?: errorResponse(UNSUPPORTED_VERSION)
    }
}
```

**15개 핸들러 (카테고리별):**

**Core (2개):**
- ApiVersionsHandler: 지원 API 버전 목록 반환
- MetadataHandler: 토픽/파티션 메타데이터 반환

**Data Path (3개):**
- ProduceHandler: 메시지 쓰기 → Log.append
- FetchHandler (비동기): 메시지 읽기 → Log.read (long-poll 지원)
- ListOffsetsHandler: 특정 시간/offset의 offset 조회

**Consumer Group (7개):**
- FindCoordinatorHandler: 그룹 코디네이터 위치 반환 (nodeId=0)
- JoinGroupHandler (비동기): 멤버를 그룹에 추가, 리벨런싱 트리거
- SyncGroupHandler (비동기): 리더가 파티션 할당 전송, 멤버들이 할당 수신
- HeartbeatHandler: 멤버 세션 타임아웃 갱신
- LeaveGroupHandler: 멤버 제거, 필요 시 리벨런싱
- OffsetCommitHandler: 파티션별 커밋된 offset 저장 (in-memory)
- OffsetFetchHandler: 파티션별 커밋된 offset 조회

**Admin (2개):**
- CreateTopicsHandler: 토픽 생성 (in-memory)
- DeleteTopicsHandler: 토픽 삭제

---

### 4.5 컨슈머 그룹 코디네이터 (server/coordinator/)

**상태 머신:**

```
┌─────────────────────────────────────────────┐
│                  EMPTY                       │
│ (그룹 초기 상태, 멤버 없음)                  │
└──────────────────┬──────────────────────────┘
                   │ (멤버 JoinGroup)
                   ↓
┌──────────────────────────────────────────────┐
│         PREPARING_REBALANCE                  │
│ (리벨런스 준비, 지연응답 축적)               │
└──────────────────┬──────────────────────────┘
                   │ (rebalance 트리거)
                   ↓
┌──────────────────────────────────────────────┐
│         COMPLETING_REBALANCE                 │
│ (리더가 할당 전송 대기)                      │
└──────────┬────────────────┬──────────────────┘
           │                │ (싱크 타임아웃)
           ↓                ↓
        STABLE        PREPARING_REBALANCE
   (정상 상태)
        ↓ (멤버 떠남 또는 타임아웃)
   PREPARING_REBALANCE
        ↓
    (모든 멤버 떠남)
    EMPTY

    ↓ (언제든)
    DEAD
    (그룹 삭제됨)
```

**Delayed-Response Pattern (Purgatory):**

JoinGroup과 SyncGroup은 CompletableFuture를 반환하며, 모든 조건이 충족될 때까지 응답을 지연합니다.

```kotlin
fun handleJoinGroup(request: JoinGroupRequest): CompletableFuture<JoinGroupResponse> {
    val future = CompletableFuture<JoinGroupResponse>()

    group.addMember(member)
    group.pendingJoinFutures[memberId] = future

    // rebalance 트리거 스케줄
    scheduler.schedule({ triggerRebalance(group) }, delayMs)

    return future  // 클라이언트는 trigger 후 complete까지 대기
}

private fun triggerRebalance(group: GroupMetadata) {
    // 모든 pending join futures를 한 번에 complete
    for ((memberId, joinFuture) in group.pendingJoinFutures) {
        joinFuture.complete(JoinGroupResponse(...))
    }
}
```

**리벨런싱 트리거 조건:**

1. 새 멤버가 STABLE 그룹에 JoinGroup 요청
2. STABLE 상태에서 멤버가 LeaveGroup
3. STABLE 상태에서 멤버 타임아웃 (heartbeat 미응답)

**Session Timeout 관리:**

```kotlin
groupMinSessionTimeoutMs = 6000      // 최소 6초
groupMaxSessionTimeoutMs = 1_800_000 // 최대 30분
```

각 멤버의 heartbeat deadline은 스케줄러에서 추적되고, 놓친 deadline은 멤버 제거 + 리벨런싱 트리거.

**In-Memory Offset Storage:**

```kotlin
data class TopicPartition(val topic: String, val partition: Int)
data class OffsetAndMetadata(val offset: Long, val leaderEpoch: Int, val metadata: String?)

class GroupMetadata {
    val committedOffsets: MutableMap<TopicPartition, OffsetAndMetadata> = mutableMapOf()
}
```

OffsetCommit 요청이 들어오면 `committedOffsets` 맵에 직접 저장하고, OffsetFetch는 이 맵에서 조회합니다. 실제 Kafka의 `__consumer_offsets` 토픽 대신 인메모리 맵을 사용하므로, 브로커 재시작 시 offset 손실.

---

### 4.6 토픽 매니저 (server/topic/)

**In-Memory Topic Registry:**

```kotlin
class TopicManager {
    private val topics = ConcurrentHashMap<String, TopicInfo>()

    fun getOrCreateTopic(name: String, numPartitions: Int): TopicInfo {
        return topics.computeIfAbsent(name) { createTopicInfo(...) }
    }
}

data class TopicInfo(
    val name: String,
    val numPartitions: Int,
    val partitions: Map<Int, PartitionInfo>,
    val isInternal: Boolean = false
)

data class PartitionInfo(
    val index: Int,
    val leaderId: Int = 0,     // 항상 0 (단일 브로커)
    val leaderEpoch: Int = 0
)
```

**Auto-Create on Produce/Metadata:**

`autoCreateTopicsEnable: Boolean = true` 설정 시:
- ProduceHandler가 토픽 없으면 자동 생성
- MetadataHandler도 필요시 생성
- 기본 파티션 수: `numPartitions: Int = 1`
- 기본 복제 계수: `defaultReplicationFactor: Short = 1` (무시됨, 단일 브로커)

---

## 5. 데이터 흐름

### 5.1 메시지 생산 (Produce)

```mermaid
sequenceDiagram
    participant Client
    participant Broker
    participant TopicManager
    participant LogManager
    participant Log

    Client->>Broker: ApiVersions(3.5)
    Broker-->>Client: [PRODUCE 3-9, FETCH 4-12, ...]

    Client->>Broker: Metadata(topic="my-topic")
    Broker->>TopicManager: getTopic("my-topic")
    alt 토픽 없음
        TopicManager->>TopicManager: getOrCreateTopic (numPartitions=1)
    end
    Broker-->>Client: [partition 0, leader=0]

    Client->>Broker: Produce(topic="my-topic", partition=0, records=[...])
    Broker->>LogManager: getOrCreateLog(TopicPartition)
    LogManager->>Log: create or get existing
    Broker->>Log: append(recordBatchBytes)
    Log->>Log: assignedBase = nextOffset
    Log->>Log: RecordBatch.writeBaseOffset(assignedBase)
    Log->>Log: activeSegment.append()
    Log->>Log: nextOffset = lastOffset + 1
    Broker-->>Client: ProduceResponse(baseOffset=0, errorCode=0)
```

**Flow:**
1. 클라이언트가 ApiVersions로 브로커 지원 버전 확인
2. Metadata 요청으로 토픽 메타데이터 조회 (없으면 자동 생성)
3. Produce 요청으로 RecordBatch 전송
4. 브로커가 할당된 baseOffset과 함께 응답

---

### 5.2 메시지 소비 (Consume)

```mermaid
sequenceDiagram
    participant Client
    participant Broker
    participant Coordinator
    participant LogManager

    Client->>Broker: FindCoordinator(groupId="my-group")
    Broker-->>Client: nodeId=0 (현재 브로커)

    Client->>Broker: JoinGroup(groupId="my-group", memberId="", ...)
    Broker->>Coordinator: handleJoinGroup()
    Coordinator->>Coordinator: addMember, schedule rebalance
    Coordinator-->>Broker: CompletableFuture (waiting)
    Broker-->>Client: (지연응답)

    par 3초 후 rebalance 트리거
        Coordinator->>Coordinator: triggerRebalance()
        Coordinator-->>Broker: complete JoinGroupResponse
        Broker-->>Client: JoinGroupResponse(leader, members)
    end

    Client->>Broker: SyncGroup(groupId, generationId, assignments=[...])
    Broker->>Coordinator: handleSyncGroup()
    Coordinator-->>Broker: CompletableFuture (waiting)

    alt 클라이언트가 리더인 경우
        Coordinator->>Coordinator: store assignments, complete all futures
        Broker-->>Client: SyncGroupResponse(assignment=[...])
    else 팔로워인 경우
        Coordinator-->>Broker: (30초 타임아웃)
        Broker-->>Client: SyncGroupResponse(assignment=[...])
    end

    loop Fetch & Offset Management
        Client->>Broker: Fetch(topics=[{name, partitions=[...]}], minBytes=1, maxWaitMs=500)
        Broker->>LogManager: getOrCreateLog(TopicPartition)
        Broker->>Broker: Log.read(fetchOffset, maxBytes)
        Broker-->>Client: FetchResponse(records=[...])

        Client->>Broker: OffsetCommit(groupId, offsets=[{topic, partition, offset}])
        Broker->>Coordinator: handleOffsetCommit()
        Coordinator->>Coordinator: store offset in committedOffsets
        Broker-->>Client: OffsetCommitResponse()

        Client->>Broker: Heartbeat(groupId, generationId)
        Broker->>Coordinator: handleHeartbeat()
        Coordinator->>Coordinator: mark member as alive
        Broker-->>Client: HeartbeatResponse()
    end
```

**Flow:**
1. FindCoordinator로 그룹 코디네이터 위치 확인 (항상 현재 브로커)
2. JoinGroup으로 그룹에 참여 (지연응답, rebalance 트리거)
3. SyncGroup으로 파티션 할당 수신
4. Fetch loop:
   - Fetch로 메시지 읽기 (long-poll 지원)
   - Heartbeat로 세션 유지
   - OffsetCommit로 offset 저장

---

## 6. 설계 결정 및 트레이드오프

| 항목 | 선택 | 대안 | 이유 |
|-----|------|------|------|
| **네트워크 I/O** | Netty | Raw NIO | 비동기 처리 용이, 성숙한 라이브러리 |
| **RecordBatch 저장** | 원본 바이트 유지 | 커스텀 포맷 | Kafka 호환성, 직렬화 효율 |
| **프로토콜 지원** | Legacy + Flexible Day 1 | Legacy만 | 모던 Kafka 클라이언트 지원 |
| **Offset 저장소** | In-memory Map | __consumer_offsets 토픽 | 단순성, 초기 구현 속도 |
| **브로커 구조** | 단일 브로커 | 클러스터 | 복잡도 감소, 학습 목표 충족 |
| **Handler 비동기** | CompletableFuture | 다른 async 패턴 | JDK 표준, Netty 호환 |
| **Index 포맷** | 상대 offset (int32) | 절대 offset (int64) | 공간 절약, 충분한 범위 (2GB span) |

---

## 7. 제한사항 및 미구현

### 미구현 기능:

| 기능 | 이유 |
|-----|------|
| **Replication/ISR** | 단일 브로커 설계 |
| **Transactions** | InitProducerId, AddPartitionsToTxn 미구현 |
| **SASL/SSL** | 보안은 범위 외 |
| **Log Compaction** | 단순 append-only 모델 |
| **Quotas/Throttling** | 성능 제한 미구현 |
| **KRaft/ZooKeeper** | 단일 브로커이므로 불필요 |
| **Exactly-Once Semantics** | 트랜잭션 미지원 |
| **Controlled Shutdown** | 정상 종료만 지원 |

### 주요 한계:

1. **Offset 손실:** 브로커 재시작 시 consumer offset 초기화
2. **메시지 손실:** ACK 최소화, 디스크 동기화 없음
3. **처리량:** 최적화되지 않은 프로토타입 구현
4. **복구:** 손상된 인덱스 자동 복구 없음

---

## 8. 빌드 및 실행

**필수 요구사항:**
- JDK 21+
- Gradle 8.0+

**빌드:**

```bash
cd /Users/ksh/kafka
./gradlew build
```

**실행:**

```bash
# 기본값 (localhost:9092)
./gradlew :app:run

# 커스텀 포트
./gradlew :app:run --args="--port 9093"

# 커스텀 데이터 디렉토리
./gradlew :app:run --args="--data-dir /var/kafka-logs"

# 모든 옵션
./gradlew :app:run --args="--host 0.0.0.0 --port 9092 --data-dir /tmp/kafka"
```

**테스트:**

```bash
# 모든 테스트
./gradlew :test:test

# 특정 테스트
./gradlew :test:test --tests "com.minikafka.integration.*"
```

**CLI 옵션:**

| 옵션 | 기본값 | 설명 |
|-----|-------|------|
| `--host` | localhost | 바인드 주소 |
| `--port` | 9092 | 리스닝 포트 |
| `--data-dir` | /tmp/mini-kafka-logs | 로그 디렉토리 |

---

## 9. 프로젝트 통계

**코드량:**

| 항목 | 값 |
|-----|-----|
| 총 Kotlin 소스 라인 | ~5,900 |
| 모듈 수 | 5 (protocol, storage, server, app, test) |
| 소스 파일 | ~80 |
| 테스트 파일 | 7 |
| 핸들러 수 | 15 |
| 지원 API | 16개 |

**테스트 커버리지:**

- **프로토콜:** MessageRoundtripTest, TypesTest (KafkaReadable)
- **스토리지:** RecordBatchTest, LogTest (append, read, recovery)
- **통합:** ProduceConsumeTest, ConsumerGroupTest, AdminTest

**모듈별 책임:**

| 모듈 | 파일 수 | 핵심 클래스 |
|-----|--------|-----------|
| protocol | ~15 | ApiKey, KafkaReadable, RequestHeader, 메시지 타입 |
| storage | ~8 | LogManager, Log, LogSegment, OffsetIndex, RecordBatch |
| server | ~45 | BrokerServer, RequestRouter, 15 handlers, GroupCoordinator |
| app | ~5 | BrokerApplication, Main |
| test | ~7 | 통합 테스트 |

---

## 10. 아키텍처 의사결정 로그

### ADR-001: Netty 기반 네트워크 레이어
- **Context:** 비동기 멀티클라이언트 처리 필요
- **Decision:** Netty ServerBootstrap + 파이프라인
- **Consequence:** 이벤트 기반 처리, CompletableFuture와 호환

### ADR-002: In-Memory Topic/Group Storage
- **Context:** 단일 브로커, 빠른 프로토타이핑
- **Decision:** ConcurrentHashMap으로 메타데이터 및 offset 저장
- **Consequence:** 브로커 재시작 시 상태 손실, 단순한 구현

### ADR-003: Flexible Protocol Support from Day 1
- **Context:** 최신 Kafka 클라이언트 지원
- **Decision:** KIP-482 flexible format + legacy 동시 지원
- **Consequence:** 조건부 인코딩/디코딩, KafkaReadable 유틸리티

### ADR-004: RecordBatch 원본 바이트 보존
- **Context:** Kafka 호환성 극대화
- **Decision:** 클라이언트가 보낸 RecordBatch 그대로 저장 (BaseOffset만 재설정)
- **Consequence:** CRC 불변성 보장, 커스텀 메시지 포맷 불필요

### ADR-005: Delayed-Response Pattern for JoinGroup/SyncGroup
- **Context:** 컨슈머 리벨런싱 조율 필요
- **Decision:** CompletableFuture로 응답 지연, 모든 멤버 도착 후 complete
- **Consequence:** Netty 파이프라인과 호환, purgatory 구현 불필요

---

## 참고 자료

- **Kafka Protocol Documentation:** https://kafka.apache.org/protocol.html
- **KIP-482 (Flexible Message Format):** https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=120627801
- **Wire Format Specification:** protocol/ 모듈의 메시지 타입 정의 참조
- **Netty 문서:** https://netty.io/

---

**작성일:** 2026-03-23
**Mini-Kafka 버전:** 0.1.0
**적용 범위:** 아키텍처 완전 개요 (프로토콜 세부사항은 별도 문서)

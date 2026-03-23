# 오프셋 관리 (Offset Management)

## 개요 (Overview)

Mini-Kafka의 오프셋 관리는 세 가지 주요 기능으로 구성됩니다:

1. **ListOffsets:** 특정 타임스탐프나 위치의 오프셋 조회
2. **OffsetCommit:** 컨슈머 그룹이 파티션의 현재 오프셋을 저장
3. **OffsetFetch:** 컨슈머 그룹의 커밋된 오프셋 조회

이 세 가지 API가 함께 작동하여 컨슈머가 재시작 후에도 이전 위치에서 계속 소비할 수 있게 합니다.

## ListOffsets 흐름 (ListOffsets Flow)

```mermaid
graph TD
    START["Client ListOffsetsRequest<br/>(topic-partition, timestamp)"]
    PARSE["Parse ListOffsetsRequest"]
    FOREACH["For each topic-partition"]
    GETLOG["LogManager.getLog<br/>(topic-partition)"]

    NOEXIST["Log not exist?"]
    ERRRESP["Return error:<br/>UNKNOWN_TOPIC_OR_PARTITION"]

    CHECKTS["Check timestamp value"]
    LATEST["timestamp == -1?"]
    EARLIEST["timestamp == -2?"]
    BYTS["else: timestamp value"]

    GETLEO["Log.logEndOffset()"]
    GETLSO["Log.logStartOffset()"]
    LOOKUP["Log.getOffsetByTimestamp<br/>(timestamp)"]

    RETLEO["Return LEO"]
    RETLSO["Return logStartOffset"]
    RETOFF["Return offset<br/>(or -1 if not found)"]

    START --> PARSE
    PARSE --> FOREACH
    FOREACH --> GETLOG
    GETLOG --> NOEXIST

    NOEXIST -->|Yes| ERRRESP
    NOEXIST -->|No| CHECKTS

    CHECKTS --> LATEST
    CHECKTS --> EARLIEST
    CHECKTS --> BYTS

    LATEST --> GETLEO
    EARLIEST --> GETLSO
    BYTS --> LOOKUP

    GETLEO --> RETLEO
    GETLSO --> RETLSO
    LOOKUP --> RETOFF

    ERRRESP --> RESP["Build ListOffsetsResponse<br/>(all partitions)"]
    RETLEO --> RESP
    RETLSO --> RESP
    RETOFF --> RESP

    RESP --> SEND["Send to client"]
```

## ListOffsetsResponse 구조 (Response Structure)

```
ListOffsetsResponse:
├── throttleTimeMs: int32 (v2+)
└── topics: array[ListOffsetsTopicResponse]
    ├── name: string
    └── partitions: array[ListOffsetsPartitionResponse]
        ├── partitionIndex: int32
        ├── errorCode: int16
        ├── timestamp: int64 (요청 timestamp)
        └── offset: int64 (대응 offset)
```

## ListOffsetsHandler 상세 (Handler Details)

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/ListOffsetsHandler.kt`

```kotlin
class ListOffsetsHandler(private val logManager: LogManager) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.LIST_OFFSETS

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion

        val readable = KafkaReadable(request.body)
        val listOffsetsRequest = ListOffsetsRequest.readFrom(readable, version)

        val topicResponses = listOffsetsRequest.topics.map { topic ->
            val partitionResponses = topic.partitions.map { partition ->
                val tp = TopicPartition(topic.name, partition.partitionIndex)
                val log = logManager.getLog(tp)

                if (log == null) {
                    // 토픽/파티션 없음
                    ListOffsetsResponse.ListOffsetsPartitionResponse(
                        partitionIndex = partition.partitionIndex,
                        errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                        timestamp = -1L,
                        offset = -1L
                    )
                } else {
                    // timestamp 값에 따른 오프셋 결정
                    val offset = when (partition.timestamp) {
                        -1L -> log.logEndOffset()         // 최신 (LEO)
                        -2L -> log.logStartOffset()        // 가장 오래된
                        else -> log.getOffsetByTimestamp(partition.timestamp) ?: -1L  // 타임스탐프 기반
                    }

                    ListOffsetsResponse.ListOffsetsPartitionResponse(
                        partitionIndex = partition.partitionIndex,
                        errorCode = ErrorCode.NONE.code,
                        timestamp = partition.timestamp,
                        offset = offset
                    )
                }
            }
            ListOffsetsResponse.ListOffsetsTopicResponse(name = topic.name, partitions = partitionResponses)
        }

        val response = ListOffsetsResponse(topics = topicResponses)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}
```

## Timestamp 특수값 (Special Timestamp Values)

| Timestamp | 의미 | 조회 방법 |
|-----------|------|---------|
| `-1` | Latest offset (최신) | `Log.logEndOffset()` |
| `-2` | Earliest offset (가장 오래된) | `Log.logStartOffset()` |
| 양수 | 특정 타임스탐프 | `Log.getOffsetByTimestamp()` |

## OffsetCommit 흐름 (OffsetCommit Flow)

```mermaid
graph TD
    START["Client OffsetCommitRequest<br/>(groupId, topics[], offsets[])"]
    PARSE["Parse OffsetCommitRequest"]
    GETGROUP["GroupCoordinator.getOrCreateGroup<br/>(groupId)"]
    FOREACH["For each topic-partition"]
    STORE["group.committedOffsets[tp]<br/>= OffsetAndMetadata(offset, leaderEpoch, metadata)"]
    BUILD["Build OffsetCommitResponse<br/>(per partition)"]
    SEND["Send to client"]

    START --> PARSE
    PARSE --> GETGROUP
    GETGROUP --> FOREACH
    FOREACH --> STORE
    STORE --> FOREACH
    FOREACH -->|Done| BUILD
    BUILD --> SEND
```

## OffsetCommit 구현 (OffsetCommit Implementation)

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`

```kotlin
fun handleOffsetCommit(request: OffsetCommitRequest): OffsetCommitResponse {
    val group = getOrCreateGroup(request.groupId)

    synchronized(group) {
        val topicResponses = request.topics.map { topic ->
            val partitionResponses = topic.partitions.map { partition ->
                val tp = TopicPartition(topic.name, partition.partitionIndex)

                // 커밋된 오프셋 저장
                group.committedOffsets[tp] = OffsetAndMetadata(
                    offset = partition.committedOffset,
                    leaderEpoch = partition.committedLeaderEpoch,
                    metadata = partition.committedMetadata
                )

                OffsetCommitResponse.OffsetCommitPartitionResponse(
                    partitionIndex = partition.partitionIndex,
                    errorCode = ErrorCode.NONE.code
                )
            }
            OffsetCommitResponse.OffsetCommitTopicResponse(
                name = topic.name,
                partitions = partitionResponses
            )
        }
        return OffsetCommitResponse(topics = topicResponses)
    }
}
```

## OffsetFetch 흐름 (OffsetFetch Flow)

```mermaid
graph TD
    START["Client OffsetFetchRequest<br/>(groupId, topics[])"]
    PARSE["Parse OffsetFetchRequest"]
    CHECKVER{"Version >= 8?<br/>(Groups[] format)"}

    OLDVER["v0-7: Flat groupId+topics format"]
    NEWVER["v8+: Groups[] format"]

    GETGROUP["groups[groupId]"]
    NOGROUP["Group not found?"]
    RETURN_NONE["Return empty/default offsets"]

    FOREACH["For each topic-partition"]
    GETOFF["committedOffsets[tp]"]
    EXISTS{"Offset committed?"}
    RETOFF["Return offset +<br/>leaderEpoch, metadata"]
    RETDEF["Return -1 (no offset)"]

    BUILD["Build OffsetFetchResponse"]
    SEND["Send to client"]

    START --> PARSE
    PARSE --> CHECKVER

    CHECKVER -->|Yes| NEWVER
    CHECKVER -->|No| OLDVER

    OLDVER --> GETGROUP
    NEWVER --> GETGROUP

    GETGROUP --> NOGROUP
    NOGROUP -->|Yes| RETURN_NONE
    NOGROUP -->|No| FOREACH

    FOREACH --> GETOFF
    GETOFF --> EXISTS
    EXISTS -->|Yes| RETOFF
    EXISTS -->|No| RETDEF

    RETURN_NONE --> BUILD
    RETOFF --> BUILD
    RETDEF --> BUILD
    BUILD --> SEND
```

## OffsetFetch 구현 (OffsetFetch Implementation)

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`

```kotlin
fun handleOffsetFetch(request: OffsetFetchRequest): OffsetFetchResponse {
    // v8+: Groups[] 형식
    if (request.groups.isNotEmpty()) {
        val groupResponses = request.groups.map { reqGroup ->
            val group = groups[reqGroup.groupId]
            val topicResponses = fetchTopicsForGroup(group, reqGroup.topics)
            OffsetFetchResponse.OffsetFetchGroupResponse(
                groupId = reqGroup.groupId,
                topics = topicResponses,
                errorCode = ErrorCode.NONE.code
            )
        }
        return OffsetFetchResponse(groups = groupResponses)
    }

    // v0-7: Flat groupId+topics 형식
    val group = groups[request.groupId]
    val topicResponses = fetchTopicsForGroup(group, request.topics)
    return OffsetFetchResponse(topics = topicResponses)
}

private fun fetchTopicsForGroup(
    group: GroupMetadata?,
    requestTopics: List<OffsetFetchRequest.OffsetFetchTopic>?
): List<OffsetFetchResponse.OffsetFetchTopicResponse> {
    return if (requestTopics == null) {
        // 모든 커밋된 오프셋 반환 (그룹별로 그룹화)
        if (group == null) emptyList()
        else synchronized(group) {
            group.committedOffsets.entries
                .groupBy { it.key.topic }
                .map { (topicName, entries) ->
                    OffsetFetchResponse.OffsetFetchTopicResponse(
                        name = topicName,
                        partitions = entries.map { (tp, oam) ->
                            OffsetFetchResponse.OffsetFetchPartitionResponse(
                                partitionIndex = tp.partition,
                                committedOffset = oam.offset,
                                committedLeaderEpoch = oam.leaderEpoch,
                                metadata = oam.metadata,
                                errorCode = ErrorCode.NONE.code
                            )
                        }
                    )
                }
        }
    } else {
        // 특정 파티션의 오프셋 반환
        requestTopics.map { topic ->
            val partitions = topic.partitionIndexes.map { partIndex ->
                val tp = TopicPartition(topic.name, partIndex)
                val oam = group?.let { synchronized(it) { it.committedOffsets[tp] } }
                OffsetFetchResponse.OffsetFetchPartitionResponse(
                    partitionIndex = partIndex,
                    committedOffset = oam?.offset ?: -1L,
                    committedLeaderEpoch = oam?.leaderEpoch ?: -1,
                    metadata = oam?.metadata,
                    errorCode = ErrorCode.NONE.code
                )
            }
            OffsetFetchResponse.OffsetFetchTopicResponse(name = topic.name, partitions = partitions)
        }
    }
}
```

## OffsetAndMetadata 데이터 구조

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/coordinator/GroupMetadata.kt`

```kotlin
data class OffsetAndMetadata(
    val offset: Long,
    val leaderEpoch: Int = -1,
    val metadata: String? = null
)
```

**필드:**
- `offset`: 커밋된 로그 오프셋
- `leaderEpoch`: 리더 epoch (Mini-Kafka에서는 기본값 -1)
- `metadata`: 임의의 메타데이터 문자열 (일반적으로 비어있음)

## 저장소 (Storage)

Mini-Kafka의 커밋된 오프셋은 **메모리에만 저장**됩니다:
```kotlin
val committedOffsets: MutableMap<TopicPartition, OffsetAndMetadata> = mutableMapOf()
```

**영속성:**
- 현재 구현에서는 메모리만 사용 (재시작 시 손실)
- 프로덕션 Kafka: `__consumer_offsets` 토픽에 저장

## 에러 코드 (Error Codes)

| 에러 | 의미 |
|------|------|
| `NONE` (0) | 성공 |
| `UNKNOWN_TOPIC_OR_PARTITION` (3) | 토픽/파티션 미존재 (ListOffsets) |
| `GROUP_LOAD_IN_PROGRESS` (14) | 그룹 로딩 중 (OffsetFetch) |
| `UNKNOWN_MEMBER_ID` (25) | 멤버 ID 미존재 (OffsetFetch) |

## 버전별 차이 (Version Differences)

### OffsetCommit
- **v0-7:** 단순 offsets 맵
- **v8+:** Groups[] 배열 형식

### OffsetFetch
- **v0-7:** Flat (groupId + topics[])
- **v8+:** Groups[] 배열 형식으로 여러 그룹 동시 조회 가능

## 타임스탐프 기반 오프셋 조회 상세

**Log.getOffsetByTimestamp() 구현:**
```kotlin
fun getOffsetByTimestamp(timestamp: Long): Long? = lock.read {
    // 모든 세그먼트를 역순으로 순회
    for ((_, seg) in segments.descendingMap()) {
        // TimeIndex.lookup(timestamp) → 가장 가까운 엔트리
        val entry = seg.timeIndex.lookup(timestamp) ?: continue

        // entry.timestamp <= 요청 timestamp면 반환
        if (entry.timestamp <= timestamp) return@read entry.offset
    }
    null
}
```

**TimeIndex:** 스파스 인덱스로 타임스탐프 → 오프셋 매핑

## 워크플로우 예시 (Workflow Example)

```
1. Consumer 시작
   → Metadata(topics)로 파티션 정보 조회
   → JoinGroup → SyncGroup → 파티션 할당 받음 (e.g., P0)

2. Offset 조회
   → OffsetFetch(groupId, [P0]) → offset=0 (처음) 또는 이전 커밋값

3. 메시지 소비
   → Fetch(offset=0, maxBytes) → records 수신
   → 처리 후 새로운 offset (e.g., 100)

4. Offset 커밋
   → OffsetCommit(groupId, [(P0, 100)])
   → 다음 fetch는 offset=100부터 시작

5. Rebalance (새 컨슈머 추가)
   → JoinGroup 재호출
   → SyncGroup로 새 할당 받음
   → OffsetFetch로 이전 커밋 오프셋 회복 → 100부터 계속 소비

6. 종료
   → LeaveGroup
   → 다른 컨슈머가 해제된 파티션 인수
```

## 성능 고려사항 (Performance Notes)

1. **메모리 저장:** OffsetFetch 응답 속도 O(1) (해시맵 조회)
2. **버전 호환:** v8+ Groups[] 형식은 여러 그룹을 한 요청에 조회 가능 (배치 성능 향상)
3. **타임스탐프 조회:** LogSegment의 TimeIndex 스파스 인덱스로 O(log n) 복잡도

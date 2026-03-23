# 메시지 생산 (Produce Flow)

## 개요 (Overview)

Produce 요청은 클라이언트에서 브로커로 메시지를 전송하는 핵심 기능입니다. Mini-Kafka는 RecordBatch 바이트를 직접 로그에 추가하는 zero-copy 방식을 사용하여 성능을 최적화합니다.

전형적인 클라이언트 워크플로우:
1. ApiVersions로 브로커 지원 버전 확인
2. Metadata로 토픽 및 파티션 정보 조회
3. Produce로 메시지 전송

## Produce 요청 흐름 (Produce Request Flow)

```mermaid
graph TD
    START["Client Produce Request"]
    PARSE["Parse ProduceRequest<br/>(topics, transactionId, etc.)"]
    TOPIC["For each topic"]
    PART["For each partition<br/>in topic"]
    CHECKEXIST["Topic exists?"]
    AUTOCREATE["autoCreateTopicsEnable?"]
    GETLOG["LogManager.getOrCreateLog<br/>(TopicPartition)"]
    CONV["Convert ByteBuf<br/>to ByteArray"]
    APPEND["Log.append<br/>(recordBytes)"]
    GETOFFSET["Return baseOffset<br/>+ logStartOffset"]
    RESP["Build ProduceResponse<br/>(all partitions)"]
    SEND["Send to client"]

    ERROR1["Return error:<br/>UNKNOWN_TOPIC_OR_PARTITION"]
    ERROR2["Return error:<br/>INVALID_REQUEST"]
    ERROR3["Return error:<br/>UNKNOWN_SERVER_ERROR"]

    START --> PARSE
    PARSE --> TOPIC
    TOPIC --> PART
    PART --> CHECKEXIST

    CHECKEXIST -->|No| AUTOCREATE
    AUTOCREATE -->|Yes| GETLOG
    AUTOCREATE -->|No| ERROR1

    CHECKEXIST -->|Yes| PART2["For each partition"]
    PART2 --> GETLOG

    GETLOG --> VALIDREC["Records exist<br/>and not empty?"]
    VALIDREC -->|No| ERROR2
    VALIDREC -->|Yes| CONV

    CONV --> APPEND
    APPEND --> GETOFFSET
    GETOFFSET --> PART

    PART -->|Done| RESP
    RESP --> SEND

    APPEND -.->|Exception| ERROR3

    ERROR1 --> RESP
    ERROR2 --> RESP
    ERROR3 --> RESP
```

## ProduceResponse 구조 (Response Structure)

```
ProduceResponse:
├── responses: array[TopicProduceResponse]
│   ├── name: string (topic name)
│   └── partitionResponses: array[PartitionProduceResponse]
│       ├── index: int32 (partition)
│       ├── errorCode: int16
│       ├── baseOffset: int64 (assigned offset)
│       └── logStartOffset: int64
└── throttleTimeMs: int32 (v1+)
```

## 구현 상세 (Implementation Details)

### ProduceHandler
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/ProduceHandler.kt`

#### 1. 요청 파싱 (Request Parsing)

```kotlin
val readable = KafkaReadable(request.body)
val produceRequest = ProduceRequest.readFrom(readable, version)
```

ProduceRequest 구조:
- `transactionId`: Optional, 트랜잭션 ID
- `acks`: Required acks (0, 1, or -1)
- `timeoutMs`: 타임아웃
- `topicData`: Topic별 produce 데이터 배열

#### 2. 토픽 레벨 처리 (Topic-Level Handling)

```kotlin
private fun handleTopic(topicData: ProduceRequest.TopicProduceData): ProduceResponse.TopicProduceResponse {
    val topicName = topicData.name

    // 토픽 존재 확인 / 자동 생성
    val topicExists = topicManager.getTopic(topicName) != null
    if (!topicExists) {
        if (config.autoCreateTopicsEnable) {
            topicManager.getOrCreateTopic(topicName, config.numPartitions)
        } else {
            // 에러 응답 반환
            return errorResponse(UNKNOWN_TOPIC_OR_PARTITION)
        }
    }

    // 파티션별 처리
    val partitionResponses = topicData.partitionData.map { partData ->
        handlePartition(topicName, partData)
    }

    return ProduceResponse.TopicProduceResponse(name = topicName, partitionResponses = partitionResponses)
}
```

#### 3. 파티션 레벨 처리 (Partition-Level Handling)

```kotlin
private fun handlePartition(
    topicName: String,
    partData: ProduceRequest.PartitionProduceData
): ProduceResponse.PartitionProduceResponse {
    val partitionIndex = partData.index
    val recordsBuf = partData.records

    if (recordsBuf == null || recordsBuf.readableBytes() == 0) {
        return error(INVALID_REQUEST, baseOffset = -1L)
    }

    return try {
        val tp = TopicPartition(topicName, partitionIndex)
        val log = logManager.getOrCreateLog(tp)

        // ByteBuf → ByteArray 변환 (zero-copy 일부)
        val recordBytes = ByteBufUtil.getBytes(recordsBuf)

        // RecordBatch 바이트를 로그에 추가
        val baseOffset = log.append(recordBytes)

        ProduceResponse.PartitionProduceResponse(
            index = partitionIndex,
            errorCode = NONE,
            baseOffset = baseOffset,
            logStartOffset = log.logStartOffset()
        )
    } catch (e: Exception) {
        error(UNKNOWN_SERVER_ERROR, baseOffset = -1L)
    }
}
```

### Log.append() 상세 (Log Append Details)

**파일:** `/Users/ksh/kafka/storage/src/main/kotlin/com/minikafka/storage/Log.kt`

```kotlin
fun append(records: ByteArray): Long = lock.write {
    require(records.size >= RecordBatch.BATCH_HEADER_SIZE)

    val assignedBase = nextOffset  // 다음 오프셋 할당
    val lastOffsetDelta = RecordBatch.readLastOffsetDelta(records)
    val maxTimestamp = readMaxTimestamp(records)

    // BaseOffset 필드 기입 (바이트 0-7, CRC는 영향 없음)
    RecordBatch.writeBaseOffset(records, 0, assignedBase)

    val lastOffset = assignedBase + lastOffsetDelta

    // 세그먼트 롤링 확인
    if (activeSegment().sizeInBytes() > 0 &&
        activeSegment().sizeInBytes() + records.size > config.segmentBytes) {
        rollSegment(lastOffset + 1)  // 새 세그먼트 생성
    }

    // 활성 세그먼트에 추가
    activeSegment().append(records, assignedBase, lastOffset, maxTimestamp)
    nextOffset = lastOffset + 1

    return assignedBase
}
```

**BaseOffset 재기입:**
- RecordBatch 헤더의 처음 8바이트는 BaseOffset (int64)
- CRC는 바이트 21부터 시작하므로, BaseOffset 변경은 CRC 영향 없음
- 따라서 안전하게 기입 가능

## RecordBatch 헤더 (RecordBatch Header)

```
Offset 0-7:    BaseOffset (int64, 이 배치의 첫 레코드 오프셋)
Offset 8-11:   Length (int32, 헤더 이후의 바이트 수)
Offset 12-13:  PartitionLeaderEpoch (int16)
Offset 14:     Magic (int8, = 2)
Offset 15-18:  CRC (int32, 바이트 21+에 대한 CRC32)
Offset 19-22:  Attributes (int32)
Offset 23-26:  LastOffsetDelta (int32)
Offset 27-34:  FirstTimestamp (int64)
Offset 35-42:  MaxTimestamp (int64)
Offset 43-50:  ProducerId (int64)
Offset 51-52:  ProducerEpoch (int16)
Offset 53-56:  BaseSequence (int32)
Offset 57-60:  RecordCount (int32)
Offset 61+:    Record (variable)
```

총 61바이트 헤더 + 레코드 바이트

## 오프셋 할당 (Offset Assignment)

- 브로커는 클라이언트에서 전송된 RecordBatch의 BaseOffset을 무시합니다.
- 대신 `nextOffset` (Log End Offset)을 baseOffset으로 사용하여 재기입합니다.
- 응답에서 `baseOffset`을 반환하므로, 클라이언트는 실제 저장된 오프셋을 알 수 있습니다.

## 에러 처리 (Error Handling)

| 에러 코드 | 원인 |
|---------|------|
| `UNKNOWN_TOPIC_OR_PARTITION` (3) | 토픽 미존재 + 자동 생성 비활성화 |
| `INVALID_REQUEST` (42) | Records 버퍼 비어있음 |
| `UNKNOWN_SERVER_ERROR` (1) | Log.append() 중 예외 발생 |

## 세그먼트 롤링 (Segment Rolling)

세그먼트가 `segmentBytes` 크기를 초과하면:
1. 새로운 LogSegment 객체 생성 (baseOffset = lastOffset + 1)
2. TreeMap에 추가
3. 새 세그먼트가 활성 세그먼트가 됨
4. 이전 세그먼트는 닫혀있지 않음 (읽기 용도로 유지)

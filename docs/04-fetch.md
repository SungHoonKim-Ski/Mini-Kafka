# 메시지 소비 (Fetch Flow)

## 개요 (Overview)

Fetch 요청은 클라이언트가 브로커에서 메시지를 가져오는 핵심 API입니다. Mini-Kafka는 long-polling 패턴을 지원하여, 데이터가 없을 때 클라이언트의 대기 시간을 최소화합니다.

**주요 특징:**
- 즉시 데이터 반환 (데이터 있음)
- Long-polling (데이터 없음, maxWaitMs 대기)
- 타임아웃 후 빈 응답 반환

## Fetch 요청 흐름 (Fetch Request Flow)

```mermaid
graph TD
    START["Client Fetch Request"]
    PARSE["Parse FetchRequest<br/>(topics, maxWaitMs, maxBytes)"]
    CHECK["Check if data<br/>available immediately?"]

    HASDATA["hasData = true"]
    NODATA["hasData = false"]
    MAXWAIT["maxWaitMs > 0?"]

    IMMEDIATE["Build response<br/>(immediate return)"]
    LONGPOLL["Schedule delayed<br/>completion"]
    SCHEDULER["scheduler.schedule<br/>(maxWaitMs timeout)"]
    WAIT["Wait for timeout"]
    RETRY["Retry read<br/>at timeout"]
    BUILD["Build response<br/>with available data"]

    START --> PARSE
    PARSE --> CHECK

    CHECK --> HASDATA
    CHECK --> NODATA

    HASDATA --> IMMEDIATE
    NODATA --> MAXWAIT

    MAXWAIT -->|No| IMMEDIATE
    MAXWAIT -->|Yes| LONGPOLL

    LONGPOLL --> SCHEDULER
    SCHEDULER --> WAIT
    WAIT --> RETRY
    RETRY --> BUILD

    IMMEDIATE --> SEND["Send FetchResponse<br/>via CompletableFuture"]
    BUILD --> SEND

    SEND --> CLIENT["Client receives<br/>records + metadata"]
```

## FetchRequest 구조 (Request Structure)

```
FetchRequest:
├── replicaId: int32 (-1 for consumer)
├── maxWaitMs: int32 (최대 대기 시간)
├── minBytes: int32 (최소 바이트)
├── maxBytes: int32 (최대 바이트)
└── topics: array[FetchTopic]
    ├── name: string
    └── partitions: array[FetchPartition]
        ├── partition: int32
        ├── fetchOffset: int64
        ├── partitionMaxBytes: int32
        └── ...
```

## FetchResponse 구조 (Response Structure)

```
FetchResponse:
├── throttleTimeMs: int32
├── responses: array[FetchTopicResponse]
│   ├── name: string
│   └── partitions: array[FetchPartitionResponse]
│       ├── partitionIndex: int32
│       ├── errorCode: int16
│       ├── highWatermark: int64 (LEO)
│       ├── lastStableOffset: int64
│       ├── logStartOffset: int64
│       └── records: bytes (RecordBatch array)
└── ...
```

## 구현 상세 (Implementation Details)

### FetchHandler
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/FetchHandler.kt`

FetchHandler는 `AsyncRequestHandler`를 구현하며, `CompletableFuture<KafkaResponse>`를 반환합니다.

#### 1. 요청 파싱 (Request Parsing)

```kotlin
override fun handleAsync(request: KafkaRequest, ctx: RequestContext): CompletableFuture<KafkaResponse> {
    val header = request.header
    val version = header.apiVersion
    val responseHeaderVersion = ApiKey.FETCH.responseHeaderVersion(version)

    val readable = KafkaReadable(request.body)
    val fetchRequest = FetchRequest.readFrom(readable, version)

    val future = CompletableFuture<KafkaResponse>()
    // ...
    return future
}
```

#### 2. 데이터 가용성 확인 (Data Availability Check)

```kotlin
val hasData = fetchRequest.topics.any { fetchTopic ->
    fetchTopic.partitions.any { fetchPartition ->
        val tp = TopicPartition(fetchTopic.name, fetchPartition.partition)
        val log = logManager.getLog(tp)
        log != null && fetchPartition.fetchOffset < log.logEndOffset()
    }
}
```

**조건:**
- 토픽-파티션 로그가 존재
- fetchOffset < LEO (가져올 데이터가 있음)

#### 3. 응답 생성 (Response Building)

```kotlin
fun buildKafkaResponse(): KafkaResponse {
    val topicResponses = fetchRequest.topics.map { fetchTopic ->
        val partitionResponses = fetchTopic.partitions.map { fetchPartition ->
            val tp = TopicPartition(fetchTopic.name, fetchPartition.partition)
            val log = logManager.getLog(tp)

            if (log == null) {
                // 토픽/파티션 없음
                FetchResponse.FetchPartitionResponse(
                    partitionIndex = fetchPartition.partition,
                    errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                    highWatermark = -1L,
                    lastStableOffset = -1L,
                    logStartOffset = -1L,
                    records = null
                )
            } else {
                val leo = log.logEndOffset()
                val fetchData = log.read(fetchPartition.fetchOffset, fetchPartition.partitionMaxBytes)
                val recordsBuf = if (fetchData != null) {
                    Unpooled.wrappedBuffer(fetchData.records)
                } else {
                    null
                }
                FetchResponse.FetchPartitionResponse(
                    partitionIndex = fetchPartition.partition,
                    errorCode = ErrorCode.NONE.code,
                    highWatermark = leo,
                    lastStableOffset = leo,
                    logStartOffset = log.logStartOffset(),
                    records = recordsBuf
                )
            }
        }
        FetchResponse.FetchTopicResponse(name = fetchTopic.name, partitions = partitionResponses)
    }

    val response = FetchResponse(responses = topicResponses)
    return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
        response.writeTo(writable, version)
    }
}
```

#### 4. Long-polling (장시간 대기)

```kotlin
if (hasData || fetchRequest.maxWaitMs <= 0) {
    // 즉시 응답
    future.complete(buildKafkaResponse())
} else {
    // maxWaitMs 대기 후 응답
    scheduler.schedule({
        future.complete(buildKafkaResponse())
    }, fetchRequest.maxWaitMs.toLong(), TimeUnit.MILLISECONDS)
}
```

**Scheduler:** 단일 스레드 `ScheduledExecutorService`
- 이름: `fetch-timeout-scheduler`
- 데몬 스레드

## Log.read() 상세 (Log Read Details)

**파일:** `/Users/ksh/kafka/storage/src/main/kotlin/com/minikafka/storage/Log.kt`

```kotlin
fun read(fetchOffset: Long, maxBytes: Int): FetchDataInfo? = lock.read {
    if (fetchOffset >= nextOffset) return@read null  // 오프셋 범위 초과

    // 요청된 오프셋을 포함하는 세그먼트 찾기
    val entry = segments.floorEntry(fetchOffset) ?: segments.firstEntry()
    entry?.value?.read(fetchOffset, maxBytes)
}
```

### LogSegment.read() 상세

**파일:** `/Users/ksh/kafka/storage/src/main/kotlin/com/minikafka/storage/LogSegment.kt`

```kotlin
fun read(startOffset: Long, maxBytes: Int): FetchDataInfo? {
    val fileSize = logChannel.size()
    if (fileSize == 0L) return null

    // OffsetIndex로 근처 파일 위치 찾기
    val entry = offsetIndex.lookup(startOffset)
    var scanPos = entry?.position?.toLong() ?: 0L

    // 첫 번째 배치를 스캔
    while (scanPos < fileSize) {
        // RecordBatch 헤더 읽기
        val headerBytes = readHeader(scanPos, fileSize)
        if (headerBytes == null) break

        val batchBaseOffset = RecordBatch.readBaseOffset(headerBytes)
        val lastOffsetDelta = RecordBatch.readLastOffsetDelta(headerBytes)

        // startOffset을 포함하는 배치를 찾았는가?
        if (batchBaseOffset + lastOffsetDelta < startOffset) {
            // 이 배치는 범위 전
            scanPos += RecordBatch.totalBatchSize(length)
            continue
        }

        if (batchBaseOffset > startOffset) {
            // 오버슈트
            break
        }

        // batchBaseOffset <= startOffset <= lastOffset → 여기서 읽기
        break
    }

    // scanPos부터 maxBytes까지 읽기
    val toRead = minOf(maxBytes.toLong(), fileSize - scanPos).toInt()
    val data = ByteArray(toRead)
    // FileChannel.read(buffer, position)로 읽기

    // 첫 번째 배치의 baseOffset과 lastOffset 추출
    val firstBase = RecordBatch.readBaseOffset(data)
    val firstLastOffsetDelta = RecordBatch.readLastOffsetDelta(data)

    return FetchDataInfo(
        records = data,
        baseOffset = firstBase,
        lastOffset = firstBase + firstLastOffsetDelta
    )
}
```

## 오프셋 인덱싱 (Offset Indexing)

OffsetIndex는 sparse index (모든 배치를 인덱싱하지 않음):
- `indexIntervalBytes` (기본 4KB)마다 인덱스 항목 기록
- 바이너리 서치로 `floorEntry(offset)` 조회 (O(log n))
- 결과 위치부터 선형 스캔

## 타임스탬프 기반 읽기 (Timestamp-based Fetch)

`FetchRequest.fetchOffset = -1` 또는 `-2`인 경우:
- `-1`: 최신 (LEO)
- `-2`: 가장 오래된 (logStartOffset)
- 양수: TimestampIndex로 오프셋 조회

## Long-polling의 이점 (Benefits)

1. **CPU 효율:** 바쁜 대기(busy loop) 제거
2. **네트워크:** 불필요한 폴링 요청 감소
3. **지연도:** 데이터 도착 시 즉시 응답 (maxWaitMs 내)

## 에러 처리 (Error Handling)

| 에러 코드 | 원인 |
|---------|------|
| `UNKNOWN_TOPIC_OR_PARTITION` (3) | 토픽/파티션 미존재 |
| `NONE` (0) | 성공 (레코드 있거나 없을 수 있음) |

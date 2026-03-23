# 스토리지 엔진 (Storage Engine)

## 개요 (Overview)

Mini-Kafka의 스토리지 엔진은 append-only log 기반 아키텍처를 사용합니다. 각 파티션은 여러 개의 LogSegment로 구성되며, 각 segment는 로그 파일, offset index, timestamp index를 포함합니다.

**핵심 특징:**
- **Append-Only:** 모든 쓰기는 파일 끝에 추가
- **Segment Rolling:** 크기 초과 시 새 segment 생성
- **Sparse Index:** 매 4KB마다 인덱스 엔트리 (CPU/메모리 효율)
- **FileChannel NIO:** 고성능 파일 I/O

## 디렉토리 구조 (Directory Structure)

```
data/
├── {topic}-{partition}/
│   ├── 00000000000000000000.log         (segment 0)
│   ├── 00000000000000000000.index       (offset index)
│   ├── 00000000000000000000.timeindex   (timestamp index)
│   ├── 00000000000000100000.log         (segment at offset 100000)
│   ├── 00000000000000100000.index
│   ├── 00000000000000100000.timeindex
│   └── ...
└── ...
```

**파일 이름:**
- baseOffset을 20자리 zero-padded 10진수로 표현
- 예: offset 0 → "00000000000000000000"
- 예: offset 100000 → "00000000000000100000"

## 로그 쓰기 경로 (Write Path)

```mermaid
graph TD
    START["Client Produce<br/>RecordBatch bytes"]
    PARSE["ProduceHandler<br/>parse request"]
    GETLOG["LogManager.getOrCreateLog<br/>(topic-partition)"]
    APPEND["Log.append<br/>(recordBytes)"]

    LOCK["acquire write lock"]
    ASSIGN["assignedBase = nextOffset<br/>(다음 오프셋 할당)"]
    READ["readLastOffsetDelta<br/>readMaxTimestamp"]
    REWRITE["RecordBatch.writeBaseOffset<br/>(바이트 0-7, CRC 영향 X)"]
    ROLL["activeSegment.sizeInBytes()<br/> + records.size<br/>> segmentBytes?"]
    NEWSEQ["rollSegment<br/>(create new)"]

    LOGSEG["activeSegment.append<br/>(records, baseOffset, lastOffset, maxTimestamp)"]
    SEGLOCK["acquire segment lock"]
    MAYINDEX["bytesSinceLastIndex<br/>>= indexIntervalBytes?"]
    ADDINDEX["offsetIndex.append<br/>(baseOffset, filePos)"]
    ADDTIME["timeIndex.maybeAppend<br/>(maxTimestamp, baseOffset)"]
    WRITE["FileChannel.write<br/>(ByteBuffer)"]
    UNLOCK["release lock"]
    RETURN["return assignedBase"]

    START --> PARSE
    PARSE --> GETLOG
    GETLOG --> APPEND
    APPEND --> LOCK
    LOCK --> ASSIGN
    ASSIGN --> READ
    READ --> REWRITE
    REWRITE --> ROLL

    ROLL -->|Yes| NEWSEQ
    ROLL -->|No| LOGSEG
    NEWSEQ --> LOGSEG

    LOGSEG --> SEGLOCK
    SEGLOCK --> MAYINDEX
    MAYINDEX -->|Yes| ADDINDEX
    MAYINDEX -->|No| WRITE
    ADDINDEX --> ADDTIME
    ADDTIME --> WRITE
    WRITE --> UNLOCK
    UNLOCK --> RETURN
```

## 로그 읽기 경로 (Read Path)

```mermaid
graph TD
    START["Client Fetch<br/>offset, maxBytes"]
    HANDLER["FetchHandler<br/>parse request"]
    LOGREAD["Log.read<br/>(fetchOffset, maxBytes)"]

    READLOCK["acquire read lock"]
    CHECK["fetchOffset >= nextOffset?"]
    FIND["segments.floorEntry<br/>(fetchOffset)"]
    SEGREADS["LogSegment.read<br/>(startOffset, maxBytes)"]

    INDEXLOOK["OffsetIndex.lookup<br/>(startOffset)"]
    GETSCAN["Get file position<br/>from index"]
    SCAN["Scan forward<br/>for first batch"]
    CHECKBATCH["batchBaseOffset <=<br/>startOffset?"]
    READDATA["FileChannel.read<br/>(scanPos, maxBytes)"]
    PARSEFIRST["Parse first batch<br/>baseOffset, lastOffset"]
    RETURN["return FetchDataInfo<br/>(records, baseOffset, lastOffset)"]

    START --> HANDLER
    HANDLER --> LOGREAD
    LOGREAD --> READLOCK
    READLOCK --> CHECK
    CHECK -->|Yes| RETURN
    CHECK -->|No| FIND
    FIND --> SEGREADS

    SEGREADS --> INDEXLOOK
    INDEXLOOK --> GETSCAN
    GETSCAN --> SCAN
    SCAN --> CHECKBATCH
    CHECKBATCH -->|No| SCAN
    CHECKBATCH -->|Yes| READDATA
    READDATA --> PARSEFIRST
    PARSEFIRST --> RETURN
```

## 구현 상세 (Implementation Details)

### Log 클래스 (Log Class)
**파일:** `/Users/ksh/kafka/storage/src/main/kotlin/com/minikafka/storage/Log.kt`

```kotlin
class Log(
    private val dir: File,
    private val config: LogConfig
) {
    // BaseOffset → LogSegment 매핑 (O(log n) 조회)
    private val segments = TreeMap<Long, LogSegment>()
    private val lock = ReentrantReadWriteLock()

    @Volatile private var nextOffset: Long = 0L

    init {
        // 기존 segment 복구
        val logFiles = dir.listFiles { f -> f.extension == "log" }?.sortedBy { ... }
        for (logFile in logFiles) {
            val segBase = logFile.nameWithoutExtension.toLong()
            val seg = LogSegment(segBase, dir, config)
            segments[segBase] = seg
            val segEnd = recoverSegmentEndOffset(seg)
            if (segEnd > nextOffset) nextOffset = segEnd
        }

        if (segments.isEmpty()) {
            // 새 로그 → 첫 segment 생성
            val seg = LogSegment(0L, dir, config)
            segments[0L] = seg
            nextOffset = 0L
        }
    }

    // ─── Append ──────────────────────────────────────
    fun append(records: ByteArray): Long = lock.write {
        require(records.size >= RecordBatch.BATCH_HEADER_SIZE)

        val assignedBase = nextOffset
        val lastOffsetDelta = RecordBatch.readLastOffsetDelta(records)
        val maxTimestamp = readMaxTimestamp(records)

        // BaseOffset 재기입 (CRC 영향 없음)
        RecordBatch.writeBaseOffset(records, 0, assignedBase)

        val lastOffset = assignedBase + lastOffsetDelta

        // Segment rolling 확인
        if (activeSegment().sizeInBytes() > 0 &&
            activeSegment().sizeInBytes() + records.size > config.segmentBytes) {
            rollSegment(lastOffset + 1)
        }

        activeSegment().append(records, assignedBase, lastOffset, maxTimestamp)
        nextOffset = lastOffset + 1

        return assignedBase
    }

    // ─── Read ────────────────────────────────────────
    fun read(fetchOffset: Long, maxBytes: Int): FetchDataInfo? = lock.read {
        if (fetchOffset >= nextOffset) return@read null

        val entry = segments.floorEntry(fetchOffset) ?: segments.firstEntry()
        entry?.value?.read(fetchOffset, maxBytes)
    }

    // ─── Metadata ────────────────────────────────────
    fun logEndOffset(): Long = lock.read { nextOffset }

    fun logStartOffset(): Long = lock.read {
        segments.firstEntry()?.value?.baseOffset ?: 0L
    }

    fun getOffsetByTimestamp(timestamp: Long): Long? = lock.read {
        for ((_, seg) in segments.descendingMap()) {
            val entry = seg.timeIndex.lookup(timestamp) ?: continue
            if (entry.timestamp <= timestamp) return@read entry.offset
        }
        null
    }

    // ─── Helpers ─────────────────────────────────────
    private fun rollSegment(newBaseOffset: Long) {
        // 이전 segment는 닫지 않음 (읽기용)
        val newSeg = LogSegment(newBaseOffset, dir, config)
        segments[newBaseOffset] = newSeg
    }

    private fun recoverSegmentEndOffset(seg: LogSegment): Long {
        // 파일 스캔으로 마지막 배치의 끝 오프셋 찾기
        // (segment 복구 시 호출)
    }
}
```

### LogSegment 클래스 (LogSegment Class)
**파일:** `/Users/ksh/kafka/storage/src/main/kotlin/com/minikafka/storage/LogSegment.kt`

```kotlin
class LogSegment(
    val baseOffset: Long,
    dir: File,
    private val config: LogConfig
) {
    private val name = baseOffset.toString().padStart(20, '0')
    private val logFile      = File(dir, "$name.log")
    private val indexFile    = File(dir, "$name.index")
    private val timeIndexFile = File(dir, "$name.timeindex")

    private val logRaf: RandomAccessFile = RandomAccessFile(logFile, "rw")
    private val logChannel: FileChannel  = logRaf.channel

    val offsetIndex = OffsetIndex(indexFile, baseOffset, config.maxIndexSize)
    val timeIndex   = TimeIndex(timeIndexFile, baseOffset, config.maxIndexSize)

    private var bytesSinceLastIndex: Int = 0
    private var writePosition: Long = logChannel.size()

    // ─── Append ──────────────────────────────────────
    fun append(records: ByteArray, baseOffset: Long, lastOffset: Long, maxTimestamp: Long) {
        val filePosition = writePosition

        // 인덱싱 확인
        if (bytesSinceLastIndex >= config.indexIntervalBytes || writePosition == 0L) {
            offsetIndex.append(baseOffset, filePosition.toInt())
            timeIndex.maybeAppend(maxTimestamp, baseOffset)
            bytesSinceLastIndex = 0
        }

        // FileChannel.write()로 버퍼 기입
        val buf = ByteBuffer.wrap(records)
        while (buf.hasRemaining()) {
            writePosition += logChannel.write(buf, writePosition)
        }

        bytesSinceLastIndex += records.size
    }

    // ─── Read ────────────────────────────────────────
    fun read(startOffset: Long, maxBytes: Int): FetchDataInfo? {
        val fileSize = logChannel.size()
        if (fileSize == 0L) return null

        // OffsetIndex로 근처 위치 찾기
        val entry = offsetIndex.lookup(startOffset)
        var scanPos = entry?.position?.toLong() ?: 0L

        // 첫 번째 배치를 스캔
        val headerBuf = ByteBuffer.allocate(RecordBatch.BATCH_HEADER_SIZE)
        while (scanPos < fileSize) {
            // 배치 헤더 읽기
            headerBuf.clear()
            var read = 0
            while (read < RecordBatch.BATCH_HEADER_SIZE && scanPos + read < fileSize) {
                val n = logChannel.read(headerBuf, scanPos + read)
                if (n <= 0) break
                read += n
            }
            if (read < RecordBatch.BATCH_HEADER_SIZE) break

            val headerBytes = headerBuf.array()
            val batchBaseOffset = RecordBatch.readBaseOffset(headerBytes)
            val batchLength     = RecordBatch.readBatchLength(headerBytes)
            val totalSize       = RecordBatch.totalBatchSize(batchLength)
            val lastOffsetDelta = RecordBatch.readLastOffsetDelta(headerBytes)

            if (batchBaseOffset + lastOffsetDelta < startOffset) {
                // 이 배치는 범위 전
                scanPos += totalSize
                continue
            }

            if (batchBaseOffset > startOffset) {
                // 오버슈트
                break
            }

            // startOffset 포함 배치 발견
            break
        }

        if (scanPos >= fileSize) return null

        // scanPos부터 maxBytes까지 읽기
        val toRead = minOf(maxBytes.toLong(), fileSize - scanPos).toInt()
        if (toRead <= 0) return null

        val data = ByteArray(toRead)
        val dataBuf = ByteBuffer.wrap(data)
        var totalRead = 0
        while (dataBuf.hasRemaining()) {
            val n = logChannel.read(dataBuf, scanPos + totalRead)
            if (n <= 0) break
            totalRead += n
        }
        if (totalRead == 0) return null

        val actualData = if (totalRead < toRead) data.copyOf(totalRead) else data

        // 첫 배치의 offset 파싱
        if (actualData.size < RecordBatch.BATCH_HEADER_SIZE) return null
        val firstBase = RecordBatch.readBaseOffset(actualData)
        val firstLastOffsetDelta = RecordBatch.readLastOffsetDelta(actualData)

        return FetchDataInfo(
            records = actualData,
            baseOffset = firstBase,
            lastOffset = firstBase + firstLastOffsetDelta
        )
    }

    fun sizeInBytes(): Long = logChannel.size()

    fun close() {
        if (!logChannel.isOpen) return
        offsetIndex.close()
        timeIndex.close()
        logChannel.close()
        logRaf.close()
    }
}
```

## RecordBatch 헤더 상세 (RecordBatch Header Details)

```
Byte Range | Type   | Field Name           | Size
-----------|--------|----------------------|------
0-7        | int64  | BaseOffset           | 8
8-11       | int32  | Length               | 4
12-13      | int16  | PartitionLeaderEpoch | 2
14         | int8   | Magic                | 1 (= 2)
15-18      | int32  | CRC                  | 4
19-22      | int32  | Attributes           | 4
23-26      | int32  | LastOffsetDelta      | 4
27-34      | int64  | FirstTimestamp       | 8
35-42      | int64  | MaxTimestamp         | 8
43-50      | int64  | ProducerId           | 8
51-52      | int16  | ProducerEpoch        | 2
53-56      | int32  | BaseSequence         | 4
57-60      | int32  | RecordCount          | 4
61+        | bytes  | Records              | variable
```

**총 61바이트 헤더 + 레코드 바이트**

**CRC 계산:** 바이트 21+ (Attributes부터)에 대한 CRC32
- BaseOffset 변경 (바이트 0-7)은 CRC에 영향 없음 → 안전하게 재기입 가능

## 인덱싱 (Indexing)

### OffsetIndex (Offset Index)

Sparse index: 모든 배치를 인덱싱하지 않음
- `indexIntervalBytes` (기본값: 4KB)마다 엔트리 기록
- 각 엔트리: (baseOffset, filePosition)
- 바이너리 서치: `floorEntry(targetOffset)` → O(log n)

```kotlin
fun append(baseOffset: Long, filePosition: Int) {
    // 인덱스 파일에 기록
    // (baseOffset - baseOffset) as int32 | filePosition as int32
}

fun lookup(targetOffset: Long): IndexEntry? {
    // 바이너리 서치로 targetOffset <= entry.baseOffset인 엔트리 찾기
}
```

### TimeIndex (Timestamp Index)

Time-to-offset 매핑:
- `maxTimestampDelta` (기본값: -1)가 아닌 배치만 기록
- 각 엔트리: (timestamp, baseOffset)
- ListOffsets 요청 처리에 사용

## Segment Rolling (세그먼트 롤링)

조건: `activeSegment().sizeInBytes() + records.size > config.segmentBytes`

**롤링 프로세스:**
1. 현재 활성 segment를 Map에서 유지 (읽기용)
2. 새로운 LogSegment 생성 (baseOffset = lastOffset + 1)
3. 새 segment를 TreeMap에 추가
4. 새 segment가 활성 segment가 됨

**미닫힘:** 이전 segment는 닫지 않음 → 오래된 offset을 요청하는 consumer가 읽을 수 있음

## 동시성 제어 (Concurrency Control)

**Log 레벨:**
- `ReentrantReadWriteLock`
- append: write lock (배타적)
- read: read lock (공유)

**LogSegment 레벨:**
- append/read는 개별 FileChannel 작업 (thread-safe)
- bytesSinceLastIndex는 volatile 변수로 보호

## 성능 최적화 (Performance Optimizations)

1. **NIO FileChannel:** 메모리 맵핑 파일 대신 FileChannel 사용
2. **Sparse Index:** 메모리/CPU 오버헤드 최소화
3. **Batch Read:** 여러 배치를 한 번에 읽기 (maxBytes 제한)
4. **Read-Write Lock:** 동시 읽기 허용

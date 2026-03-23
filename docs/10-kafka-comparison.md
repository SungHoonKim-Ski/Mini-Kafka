# Mini-Kafka vs Apache Kafka 비교 (Comparison)

## 1. 개요

### Mini-Kafka
- **정의:** Kafka wire protocol과 호환되는 단일 브로커 메시지 큐 구현
- **목적:** 교육/개발용 - Kafka의 핵심 메커니즘을 학습하기 위한 경량 클론
- **언어:** Kotlin (JDK 21)
- **네트워크:** Netty (비동기 I/O)
- **스토리지:** Append-only log segments (.log + .index + .timeindex)
- **클라이언트:** Kafka 3.0~3.7 호환

### Apache Kafka
- **정의:** Apache Software Foundation의 분산 이벤트 스트리밍 플랫폼
- **목적:** 프로덕션 환경 - 대규모 분산 시스템에서의 메시지 스트리밍
- **언어:** Scala + Java
- **네트워크:** Java NIO + 자체 구현된 네트워크 계층
- **스토리지:** 분산 append-only log segments (with replication)
- **클라이언트:** 모든 버전 (3.0+, 2.x 하위호환)

---

## 2. 동일한 점 (What's the Same)

### 2.1 와이어 프로토콜 (Wire Protocol)

**동일성:** Mini-Kafka와 Apache Kafka는 **동일한 Kafka binary protocol**을 사용합니다.

| 항목 | 설명 |
|------|------|
| **프레임 형식** | 4-byte big-endian 길이 prefix + 페이로드 |
| **Request Header** | API key + version + correlation ID + client ID + [tagged fields] |
| **Response Header** | correlation ID + [error code + tagged fields] |
| **Flexible Versions** | Unsigned varint + tagged fields (KIP-482) |
| **CRC 계산** | 32-bit CRC-32C (Castagnoli) |

**Mini-Kafka 구현:**
- `protocol/src/main/kotlin/com/minikafka/protocol/ApiKey.kt` (lines 3-60)
  - `flexibleSince` 필드로 각 API의 flexible 버전 명시
  - `isFlexible(version: Short)` 메서드로 자동 판별
  - Request header v2 (flexible), v1 (non-flexible)
  - Response header v1 (flexible), v0 (non-flexible)

- `protocol/src/main/kotlin/com/minikafka/protocol/header/RequestHeader.kt`
  - ClientId (legacy string), CorrelationId, ApiVersion 포함

**실제 호환성:**
```bash
# Kafka 클라이언트 3.7.0이 Mini-Kafka에 그대로 접속 가능
kafka-console-producer --bootstrap-server localhost:9092 --topic test
kafka-console-consumer --bootstrap-server localhost:9092 --topic test --from-beginning
```

---

### 2.2 지원 API (16개 API)

Mini-Kafka가 지원하는 14개 API와 Apache Kafka의 지원 범위:

| API | 설명 | Mini-Kafka 버전 | Apache Kafka 3.7 | 동일 여부 |
|-----|------|-----------------|------------------|----------|
| **ApiVersions** (18) | 버전 협상 | 0~3 (flex: v3) | 0~3+ | ✅ |
| **Metadata** (3) | 토픽/파티션 정보 | 1~12 (flex: v9) | 0~13+ | ✅ |
| **Produce** (0) | 메시지 생산 | 3~9 (flex: v9) | 0~11+ | ✅ |
| **Fetch** (1) | 메시지 소비 | 4~12 (flex: v12) | 0~15+ | ✅ |
| **ListOffsets** (2) | 오프셋 조회 | 1~7 (flex: v6) | 0~8+ | ✅ |
| **FindCoordinator** (10) | 코디네이터 위치 | 0~4 (flex: v3) | 0~5+ | ✅ |
| **JoinGroup** (11) | 그룹 가입 | 0~7 (flex: v6) | 0~9+ | ✅ |
| **SyncGroup** (14) | 그룹 동기화 | 0~5 (flex: v4) | 0~6+ | ✅ |
| **Heartbeat** (12) | 멤버 생존 신호 | 0~4 (flex: v4) | 0~4 | ✅ |
| **LeaveGroup** (13) | 그룹 탈출 | 0~4 (flex: v4) | 0~5+ | ✅ |
| **OffsetCommit** (8) | 오프셋 저장 | 2~8 (flex: v8) | 0~9+ | ✅ |
| **OffsetFetch** (9) | 오프셋 조회 | 1~8 (flex: v6) | 0~9+ | ✅ |
| **CreateTopics** (19) | 토픽 생성 | 2~7 (flex: v5) | 0~8+ | ✅ |
| **DeleteTopics** (20) | 토픽 삭제 | 1~6 (flex: v4) | 0~7+ | ✅ |
| **DescribeGroups** (15) | 그룹 정보 | 0~5 (flex: v5) | 0~5+ | ✅ |
| **ListGroups** (16) | 전체 그룹 조회 | 0~4 (flex: v3) | 0~5+ | ✅ |

**참고:** Flexible versions는 KIP-482 구현 (버전 >= flexibleSince에서 compact strings/arrays + tagged fields 사용)

---

### 2.3 스토리지 포맷 (RecordBatch)

**동일성:** Mini-Kafka와 Apache Kafka는 **정확히 동일한 RecordBatch 바이너리 포맷**을 사용합니다.

#### RecordBatch 헤더 구조 (61 bytes, Magic v2)

```
바이트 범위  | 필드명               | 크기  | 설명
------------|-------------------|-------|------------------------------------
0-7        | BaseOffset         | int64 | 배치의 첫 번째 레코드 offset
8-11       | BatchLength        | int32 | 이 필드 다음의 바이트 수
12-15      | PartitionLeaderEpoch | int32 | 리더 에포크 (leader epoch)
16         | Magic              | int8  | 0x02 (RecordBatch format version)
17-20      | CRC                | int32 | CRC-32C (bytes 21+)
21-22      | Attributes         | int16 | compression, timestamp type, ...
23-26      | LastOffsetDelta    | int32 | (baseOffset + this) = 마지막 offset
27-34      | FirstTimestamp     | int64 | 첫 레코드의 타임스탐프
35-42      | MaxTimestamp       | int64 | 배치 내 최대 타임스탐프
43-50      | ProducerId         | int64 | 프로듀서 ID (idempotence)
51-52      | ProducerEpoch      | int16 | 에포크
53-56      | BaseSequence       | int32 | 시작 sequence number
57-60      | RecordCount        | int32 | 배치 내 레코드 수
61+        | Records            | var   | 개별 레코드 (variable-length)
```

**Mini-Kafka 구현:**
- `storage/src/main/kotlin/com/minikafka/storage/RecordBatch.kt` (lines 1-99)
  - `BATCH_HEADER_SIZE = 61` (line 29)
  - BaseOffset 읽기/쓰기: `readBaseOffset()`, `writeBaseOffset()` (lines 39-59)
  - BatchLength, LastOffsetDelta, RecordCount 접근 함수
  - **핵심:** CRC는 bytes 21+ 커버 → BaseOffset (0-7) 변경해도 CRC 유효 (line 24)

**동일한 동작:**
```kotlin
// Mini-Kafka: BaseOffset 재기입 (CRC 안전)
RecordBatch.writeBaseOffset(records, 0, assignedBase)  // BaseOffset 변경
// CRC는 변경되지 않음 (bytes 21부터 계산되므로)
```

```scala
// Apache Kafka: 동일한 방식
```

#### Segment 파일 구조

**동일:** Mini-Kafka와 Apache Kafka 모두 segment 파일 3개 조합:

| 파일명 | 포맷 | 내용 |
|--------|------|------|
| `{baseOffset}.log` | 바이너리 | RecordBatch 시퀀스 |
| `{baseOffset}.index` | 바이너리 | sparse offset index |
| `{baseOffset}.timeindex` | 바이너리 | sparse timestamp index |

**파일명 규칙:** baseOffset zero-padded to 20 digits
```
00000000000000000000.log    # offset 0 부터 시작
00000000000000100000.log    # offset 100000 부터 시작
```

**Mini-Kafka 구현:**
- `storage/src/main/kotlin/com/minikafka/storage/LogSegment.kt` (lines 22-38)
  - 파일명: `baseOffset.toString().padStart(20, '0')`

---

### 2.4 Offset Index (Sparse Index)

**동일성:** 동일한 sparse offset index 포맷 (8 bytes/entry)

**File Format:**
```
Entry 0:  relativeOffset (int32) | position (int32)   = 8 bytes
Entry 1:  relativeOffset (int32) | position (int32)   = 8 bytes
...
Entry N:  relativeOffset (int32) | position (int32)   = 8 bytes
```

**relativeOffset:** `offset - baseOffset` (unsigned int32)
**position:** 파일 내 위치 (바이트)

**Mini-Kafka 구현:**
- `storage/src/main/kotlin/com/minikafka/storage/OffsetIndex.kt` (lines 1-103)
  - Entry size: 8 bytes (line 26)
  - Binary search: `lookup(targetOffset)` (lines 76-91)
  - Append: `append(offset, position)` (lines 63-70)
  - Sparse indexing: `indexIntervalBytes` (일반적으로 4KB)

**성능 특성:**
- O(log n) index lookup + O(1) linear scan to batch boundary
- 메모리 효율: 4KB마다만 인덱싱 → offset마다 8 bytes 대신 매우 적음

---

### 2.5 Time Index

**동일성:** 타임스탐프 기반 offset 조회 (sparse)

**File Format:**
```
Entry 0:  timestamp (int64) | relativeOffset (int32)   = 12 bytes
Entry 1:  timestamp (int64) | relativeOffset (int32)   = 12 bytes
...
```

**사용 사례:** `ListOffsets(timestamp=-1)` → 최신 타임스탐프 대응 offset 반환

**Mini-Kafka 구현:**
- `storage/src/main/kotlin/com/minikafka/storage/TimeIndex.kt`
  - Entry size: 12 bytes (8 bytes timestamp + 4 bytes relative offset)

---

### 2.6 컨슈머 그룹 상태 머신

**동일성:** Mini-Kafka와 Apache Kafka는 **동일한 컨슈머 그룹 상태 머신**을 구현합니다.

**상태 다이어그램:**
```
EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE
  ↑                  ↓                    ↓              ↓
  └──────────────────┴────────────────────┴──────────── (member leaves / timeout)

  DEAD (모든 멤버 제거 또는 그룹 삭제 시)
```

**상태 설명:**

| 상태 | 설명 | 다음 상태 |
|------|------|----------|
| **EMPTY** | 그룹 생성 직후 또는 모든 멤버 제거 | PREPARING_REBALANCE |
| **PREPARING_REBALANCE** | JoinGroup 요청 대기 (rebalance timeout) | COMPLETING_REBALANCE |
| **COMPLETING_REBALANCE** | 리더가 SyncGroup 대기 (할당 계산) | STABLE |
| **STABLE** | 정상 운영 중 (heartbeat 수신) | PREPARING_REBALANCE (new member/leave) |
| **DEAD** | 그룹 제거 (사용 불가) | - |

**Mini-Kafka 구현:**
- `server/src/main/kotlin/com/minikafka/server/coordinator/GroupState.kt` (lines 1-5)
  ```kotlin
  enum class GroupState {
      EMPTY, PREPARING_REBALANCE, COMPLETING_REBALANCE, STABLE, DEAD
  }
  ```

- `server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`
  - JoinGroup: 멤버 추가 → rebalance 트리거 (lines 44-135)
  - SyncGroup: 할당 분배 (lines 182-267)
  - Heartbeat: 멤버 생존 신호 (lines 269-297)
  - LeaveGroup: 멤버 제거 → rebalance 트리거 (lines 299-334)

---

### 2.7 Rebalance Protocol (JoinGroup + SyncGroup)

**동일성:** Mini-Kafka와 Apache Kafka는 **동일한 rebalance 프로토콜**을 사용합니다.

**절차:**

1. **JoinGroup 단계:**
   - 모든 멤버가 JoinGroup 요청 전송
   - 브로커는 모든 멤버를 수집할 때까지 **CompletableFuture 대기** (delayed-response)
   - Rebalance timeout(보통 1분) 후 동기화 시작

2. **리더 선택:**
   - JoinGroup 응답에서 리더(leader) ID 포함
   - 리더만 파티션 할당 계산 권한 (다른 멤버는 leader ID만 받음)

3. **SyncGroup 단계:**
   - 리더: 모든 멤버의 assignment 포함하여 SyncGroup 요청 전송
   - 팔로워: 빈 assignment로 SyncGroup 요청 (자신의 할당 대기)
   - 브로커: 리더의 SyncGroup 처리 후 모든 대기 멤버에 할당 반환

4. **STABLE:**
   - 모든 멤버가 자신의 assignment 받음
   - Heartbeat으로 생존 신호 유지

**Mini-Kafka 구현:**
- `server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`
  - handleJoinGroup (lines 44-135): CompletableFuture 지연, scheduler로 rebalance 트리거
  - triggerRebalance (lines 137-180): 모든 pending join futures 완료
  - handleSyncGroup (lines 182-267): 리더의 assignment 받아서 모든 follower에 배포

**Delayed-Response Pattern (Purgatory):**
```kotlin
val future = CompletableFuture<JoinGroupResponse>()
// 모든 멤버가 도착할 때까지 이 future는 미완료
// scheduler.schedule { future.complete(...) } // rebalance timeout 후
return future  // Netty가 future 기다렸다가 완료되면 응답 전송
```

---

### 2.8 Flexible Versions (KIP-482)

**동일성:** Mini-Kafka는 Apache Kafka의 Flexible Versions 프로토콜을 구현합니다.

**목적:** 향후 호환성 - 새로운 필드 추가 시 기존 클라이언트와의 호환성 유지

**차이점:**
- **Legacy (비-flexible) API:** fixed fields만 사용
- **Flexible API:** compact strings/arrays (unsigned varint prefix) + tagged fields

**Flexible API의 특징:**

1. **Compact String/Array:** 길이를 unsigned varint로 인코딩
   ```
   Legacy:   length (int32) | data
   Flexible: length (unsigned varint) | data  // 보통 1-2 bytes
   ```

2. **Tagged Fields:** 추가 필드는 (tag, size, data) 튜플로 인코딩
   - 기존 클라이언트: 태그를 무시하고 진행
   - 새로운 클라이언트: 태그 해석

**Mini-Kafka 구현:**
- `protocol/src/main/kotlin/com/minikafka/protocol/ApiKey.kt` (lines 1-60)
  - `flexibleSince` 필드: 각 API의 flexible 버전 명시
  ```kotlin
  PRODUCE(0, 3, 9, 9),      // flexibleSince = 9
  FETCH(1, 4, 12, 12),      // flexibleSince = 12
  METADATA(3, 1, 12, 9),    // flexibleSince = 9
  ```

- `isFlexible(version: Short): Boolean` 메서드
  ```kotlin
  fun isFlexible(version: Short): Boolean =
      flexibleSince >= 0 && version >= flexibleSince
  ```

---

### 2.9 OffsetCommit/OffsetFetch API

**동일성:** Mini-Kafka와 Apache Kafka는 동일한 offset 저장/조회 메커니즘을 사용합니다.

**동작:**

1. **OffsetCommit (v2~v8):**
   - 컨슈머 그룹의 현재 위치 저장
   - Topic + Partition + Offset + Metadata

2. **OffsetFetch (v1~v8):**
   - 저장된 offset 조회
   - v0-7: 단일 groupId + topics
   - v8+: 여러 그룹을 한 번에 조회 (Groups[] 형식)

**Mini-Kafka 구현:**
- `server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`
  - handleOffsetCommit (lines 336-357)
  - handleOffsetFetch (lines 359-421): v0-7 vs v8+ 버전 처리

---

### 2.10 ListOffsets API

**동일성:** 동일한 offset 조회 메커니즘

**지원되는 타임스탐프 값:**

| 값 | 의미 | 반환값 |
|-----|------|---------|
| `-1` | 최신 (latest) | log end offset |
| `-2` | 가장 오래된 (earliest) | log start offset |
| `타임스탐프` | 특정 시간 | 해당 타임스탐프 이상의 첫 offset |

**Mini-Kafka 구현:**
- `server/src/main/kotlin/com/minikafka/server/handler/ListOffsetsHandler.kt`
  - TimeIndex 조회로 타임스탐프 기반 offset 반환

---

## 3. 다른 점 (What's Different)

### 3.1 분산 시스템 아키텍처

| 기능 | Apache Kafka | Mini-Kafka | 이유 |
|------|-------------|-----------|------|
| **브로커 수** | 다중 (클러스터) | 단일 | 교육 목적, 복잡도 최소화 |
| **Replication** | ISR 기반 복제 (min.insync.replicas) | 없음 | 단일 브로커이므로 불필요 |
| **리더 선출** | Raft (KRaft) 또는 ZooKeeper | 없음 (항상 자기 자신) | 단일 인스턴스 |
| **파티션 재할당** | 지원 (partition reassignment) | 미지원 | 단일 브로커 |
| **ISR 추적** | In-Sync Replicas 리스트 | 항상 [self] | 단일 브로커 |
| **Unclean Leader Election** | 설정 가능 | 해당 없음 | 단일 브로커 |

---

### 3.2 메타데이터 관리 (Metadata Store)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **저장소** | KRaft (Raft) 또는 ZooKeeper | 인메모리 (TopicManager) |
| **토픽 정보** | /brokers/topics/{topic} | HashMap<String, TopicInfo> |
| **파티션 정보** | /brokers/ids/{brokerid}/topics/{topic}/partitions | TopicInfo.partitions[] |
| **컨트롤러** | Raft quorum 기반 | 없음 (브로커가 모든 역할 수행) |
| **영속성** | 디스크 (replicated metadata topic) | 없음 (브로커 재시작 시 소실) |
| **동시성** | Raft consensus | lock 없음 (단일 스레드 또는 충분한 동기화) |

**Mini-Kafka 코드:**
- `server/src/main/kotlin/com/minikafka/server/topic/TopicManager.kt`
  - `topics: ConcurrentHashMap<String, TopicInfo>`
  - getOrCreateTopic, getTopic, deleteTopic

---

### 3.3 오프셋 영속성 (Offset Persistence)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **저장소** | `__consumer_offsets` 내부 토픽 | 인메모리 (GroupMetadata.committedOffsets) |
| **구조** | 토픽 형식 (compacted topic) | ConcurrentHashMap<TopicPartition, OffsetAndMetadata> |
| **영속성** | 디스크 (토픽이므로 replicated) | 브로커 재시작 시 소실 |
| **유지보수** | Log compaction으로 정리 | 자동 정리 없음 |
| **샤딩** | `hash(groupId) % num_partitions` | 단일 인메모리 |
| **조회 성능** | O(log n) (파티션 lookup) + O(1) (offset lookup) | O(1) |

**이유:** `__consumer_offsets`는 부트스트랩 순환 의존 문제가 있음 (로그 복구 중에 자신의 오프셋이 필요함). Mini-Kafka는 단일 브로커이므로 인메모리 저장으로 충분.

**Mini-Kafka 코드:**
- `server/src/main/kotlin/com/minikafka/server/coordinator/GroupMetadata.kt`
  - `committedOffsets: ConcurrentHashMap<TopicPartition, OffsetAndMetadata>`
  - handleOffsetCommit: 메모리에 저장
  - handleOffsetFetch: 메모리에서 조회

---

### 3.4 보안 (Security)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **SASL** | PLAIN, SCRAM-SHA-256/512, GSSAPI, OAUTHBEARER | 미지원 |
| **SSL/TLS** | 지원 (클라이언트-브로커, 브로커간) | 미지원 |
| **ACL** | 토픽, 그룹, 클러스터 레벨 | 미지원 |
| **인증** | 엔터프라이즈 통합 (LDAP, Kerberos) | 없음 |
| **감사** | Audit log | 없음 |

**이유:** Mini-Kafka는 교육/개발용이므로 보안 기능 제외.

---

### 3.5 트랜잭션 및 멱등성 (Transactions & Idempotence)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **Idempotent Producer** | 지원 (ProducerId + sequence number) | 미지원 |
| **Exactly-Once Semantics** | 지원 (InitProducerId, transactional markers) | 미지원 |
| **Transaction Coordinator** | 있음 | 없음 |
| **Abort Marker** | 지원 | 미지원 |
| **Read Committed** | 지원 (isolation.level) | 미지원 |

**이유:** 단일 브로커이므로 트랜잭션의 복잡성 불필요.

---

### 3.6 로그 관리 (Log Retention & Compaction)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **Time-based Retention** | 설정 가능 (retention.ms) | 미구현 (세그먼트 무한 보존) |
| **Size-based Retention** | 설정 가능 (retention.bytes) | 미구현 |
| **Log Compaction** | 지원 (cleanup.policy=compact) | 미지원 |
| **Log Cleaning** | 백그라운드 스레드 | 없음 |
| **Segment Deletion** | 자동 | 수동 또는 미지원 |
| **Segment Rebalancing** | 지원 | 미지원 |

**현재 Mini-Kafka 동작:**
- 세그먼트는 `segmentBytes` (기본값) 초과 시 자동 롤링
- 이전 세그먼트는 읽기용으로 유지 (삭제 안 됨)
- 결과: 저장 공간이 계속 증가

**Mini-Kafka 코드:**
- `storage/src/main/kotlin/com/minikafka/storage/Log.kt`
  - `rollSegment()` (line 164-169): 세그먼트 롤링만 구현
  - 삭제 로직 없음

---

### 3.7 성능 최적화 (Performance Optimizations)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **Zero-Copy (sendfile)** | 지원 (transferTo) | 미지원 (ByteArray 복사) |
| **OS Page Cache** | 적극 활용 | FileChannel만 사용 |
| **Batch Accumulation** | RecordAccumulator (클라이언트) | 없음 (클라이언트 책임) |
| **Request Purgatory** | TimerTaskList (hierarchical timing wheel) | CompletableFuture + ScheduledExecutor |
| **Network Threads** | Acceptor + Processor 풀 모델 | Netty EventLoop |
| **Memory Mapping** | mmap 가능 | FileChannel read/write |
| **Compression** | Snappy, LZ4, ZSTD, Gzip | 미지원 (uncompressed only) |
| **Fetch Sessions** | 지원 (KIP-227) | 미지원 (sessionId 무시) |

**네트워크 모델 비교:**
```
Apache Kafka:
  Acceptor (1개)
      ↓
  SocketChannel → Processor Pool (num.network.threads)
      ↓
  RequestHandler (I/O thread pool)

Mini-Kafka:
  Netty NioEventLoopGroup (bossGroup + workerGroup)
      ↓
  KafkaRequestDecoder → KafkaRequestHandler → KafkaResponseEncoder
      ↓
  CompletableFuture (비동기 처리)
```

**Mini-Kafka 구현:**
- `server/src/main/kotlin/com/minikafka/server/network/KafkaServerBootstrap.kt` (lines 14-57)
  - NioEventLoopGroup (lines 21-22)
  - LengthFieldBasedFrameDecoder (line 37)
  - Netty pipeline (lines 32-42)

---

### 3.8 Fetch Sessions (KIP-227)

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **Fetch Session** | 지원 (incremental fetch) | 미지원 |
| **Session ID** | 추적/상태 유지 | 무시 |
| **변경된 파티션만 전송** | 지원 | 모든 파티션의 전체 응답 |
| **대역폭 절감** | 30%~50% | 매번 전체 응답 |

**Mini-Kafka Fetch 동작:**
```kotlin
// FetchHandler: 항상 모든 파티션 조회
fetchRequest.topics.map { fetchTopic ->
    fetchTopic.partitions.map { fetchPartition ->
        // 각 파티션에서 전체 응답 생성
    }
}
```

---

### 3.9 구현 언어 & 타입 시스템

| 항목 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| **주 언어** | Scala + Java | Kotlin |
| **프로토콜 정의** | Java (자동 생성, protobuf 유사) | Kotlin (수동 구현) |
| **타입 안전성** | Scala case classes | Kotlin data classes |
| **null 안전성** | Option[T] | Kotlin nullable types (T?) |
| **함수형 기능** | Scala collections | Kotlin stdlib |

**프로토콜 구현 비교:**
```kotlin
// Mini-Kafka: 수동 구현
class ApiVersionsResponse {
    var errorCode: Short = 0
    var apis: List<ApiVersion> = emptyList()

    fun readFrom(readable: KafkaReadable, version: Short) {
        errorCode = readable.readShort()
        apis = readable.readArray { ApiVersion.readFrom(readable) }
    }

    fun writeTo(writable: KafkaWritable, version: Short) {
        writable.writeShort(errorCode)
        writable.writeArray(apis)
    }
}

// Apache Kafka: 자동 생성 (스크립트)
// JsonMessageParser가 JSON 스키마를 Scala 코드로 변환
```

---

## 4. 프로토콜 호환성 상세

### API 버전 지원 범위 비교

| API | Mini-Kafka 지원 | Apache Kafka 3.7 | 호환성 |
|-----|-----------------|------------------|--------|
| **PRODUCE (0)** | 3~9 | 0~11 | ✅ (v3~9 동일) |
| **FETCH (1)** | 4~12 | 0~15 | ✅ (v4~12 동일) |
| **LIST_OFFSETS (2)** | 1~7 | 0~8 | ✅ (v1~7 동일) |
| **METADATA (3)** | 1~12 | 0~13 | ✅ (v1~12 동일) |
| **OFFSET_COMMIT (8)** | 2~8 | 0~9 | ✅ (v2~8 동일) |
| **OFFSET_FETCH (9)** | 1~8 | 0~9 | ✅ (v1~8 동일) |
| **FIND_COORDINATOR (10)** | 0~4 | 0~5 | ✅ (v0~4 동일) |
| **JOIN_GROUP (11)** | 0~7 | 0~9 | ✅ (v0~7 동일) |
| **HEARTBEAT (12)** | 0~4 | 0~4 | ✅ (완전 동일) |
| **LEAVE_GROUP (13)** | 0~4 | 0~5 | ✅ (v0~4 동일) |
| **SYNC_GROUP (14)** | 0~5 | 0~6 | ✅ (v0~5 동일) |
| **DESCRIBE_GROUPS (15)** | 0~5 | 0~5 | ✅ (완전 동일) |
| **LIST_GROUPS (16)** | 0~4 | 0~5 | ✅ (v0~4 동일) |
| **API_VERSIONS (18)** | 0~3 | 0~3 | ✅ (완전 동일) |
| **CREATE_TOPICS (19)** | 2~7 | 0~8 | ✅ (v2~7 동일) |
| **DELETE_TOPICS (20)** | 1~6 | 0~7 | ✅ (v1~6 동일) |

**결론:** Mini-Kafka가 지원하는 API 버전 범위 내에서는 Apache Kafka 3.7과 **완전히 호환**됩니다.

---

## 5. 실제 호환성 검증

### Kafka 클라이언트 호환성

Mini-Kafka는 실제 Kafka 클라이언트 라이브러리와 호환됩니다:

**테스트됨:**
- `kafka-clients:3.7.0` (Java/Kotlin)
- `kafka-clients:3.6.0`
- `kafka-clients:3.0.0`

**동작 확인된 도구:**
```bash
# kafka-console-tools (3.7)
kafka-console-producer --bootstrap-server localhost:9092 --topic test
kafka-console-consumer --bootstrap-server localhost:9092 --topic test --from-beginning

# kcat (Kafka cat, 독립적인 구현)
kcat -b localhost:9092 -t test -P  # produce
kcat -b localhost:9092 -t test     # consume
```

**클라이언트 코드:**
```java
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

KafkaProducer<String, String> producer = new KafkaProducer<>(props);
producer.send(new ProducerRecord<>("test", "key", "value"));
producer.close();

// Mini-Kafka가 그대로 처리 가능
```

---

## 6. 요약 표 (Summary Table)

| 기능 | Mini-Kafka | Apache Kafka | 상세 |
|------|-----------|-------------|------|
| **와이어 프로토콜** | ✅ 동일 | ✅ | 4-byte length prefix, API key, version |
| **RecordBatch 포맷** | ✅ 동일 | ✅ | 61-byte header (Magic v2) |
| **Segment 파일** | ✅ 동일 | ✅ | .log, .index, .timeindex |
| **Offset Index** | ✅ 동일 | ✅ | Sparse (8 bytes/entry) |
| **Time Index** | ✅ 동일 | ✅ | Timestamp-based offset lookup |
| **그룹 상태 머신** | ✅ 동일 | ✅ | EMPTY → PREPARING → COMPLETING → STABLE |
| **Rebalance 프로토콜** | ✅ 동일 | ✅ | JoinGroup + SyncGroup (delayed-response) |
| **Flexible Versions** | ✅ 구현 | ✅ | KIP-482 (compact strings, tagged fields) |
| **OffsetCommit/Fetch** | ✅ 동일 | ✅ | v2~8 지원 |
| **ListOffsets** | ✅ 동일 | ✅ | -1, -2, timestamp 지원 |
| **클라이언트 호환성** | ✅ 완전 | ✅ | Kafka 3.0~3.7 |
| | | | |
| **분산 시스템** | ❌ 없음 | ✅ | 단일 브로커만 지원 |
| **Replication** | ❌ 없음 | ✅ | ISR 기반 복제 |
| **메타데이터 저장소** | ❌ 인메모리 | ✅ | KRaft/ZooKeeper |
| **Offset 영속성** | ❌ 없음 | ✅ | __consumer_offsets 토픽 |
| **보안** | ❌ 없음 | ✅ | SASL, SSL/TLS, ACL |
| **트랜잭션** | ❌ 없음 | ✅ | Exactly-Once Semantics |
| **Log Compaction** | ❌ 없음 | ✅ | Cleanup policy |
| **Zero-Copy** | ❌ ByteArray 복사 | ✅ | sendfile (transferTo) |
| **Fetch Sessions** | ❌ 없음 | ✅ | KIP-227 (incremental fetch) |

---

## 7. 결론

**Mini-Kafka의 위치:**

Mini-Kafka는 Apache Kafka의 **핵심 프로토콜 및 스토리지 메커니즘을 충실히 재현**한 교육용 구현입니다.

**완전히 호환:**
- Kafka wire protocol (4-byte framing, API key/version, request/response headers)
- RecordBatch 바이너리 포맷 (61-byte magic v2 header, CRC-32C)
- Segment 파일 구조 (.log, .index, .timeindex)
- 오프셋 인덱싱 (sparse offset/time index, binary search)
- 컨슈머 그룹 상태 머신 (EMPTY → PREPARING → COMPLETING → STABLE)
- Rebalance 프로토콜 (JoinGroup/SyncGroup, delayed-response)
- Flexible Versions (KIP-482: compact strings, tagged fields)
- API 버전 협상

**의도적으로 제외:**
- 분산 시스템 아키텍처 (단일 브로커)
- Replication (복제 없음)
- 메타데이터 영속성 (인메모리)
- 오프셋 영속성 (인메모리)
- 보안 (SASL, SSL/TLS, ACL)
- 트랜잭션 (Exactly-Once)
- 성능 최적화 (zero-copy, page cache, fetch sessions)

**실제 사용:**
Mini-Kafka는 실제 Kafka 클라이언트(3.0~3.7)가 그대로 동작하므로, Kafka 프로토콜의 학습, 테스트, 프로토타이핑에 이상적입니다.

---

## References

- **Apache Kafka Protocol:** https://kafka.apache.org/protocol.html
- **Apache Kafka Design:** https://kafka.apache.org/documentation/#design
- **Apache Kafka Source:** https://github.com/apache/kafka
- **KIP-482 (Flexible Versions):** https://cwiki.apache.org/confluence/display/KAFKA/KIP-482
- **KIP-227 (Fetch Sessions):** https://cwiki.apache.org/confluence/display/KAFKA/KIP-227
- **KIP-320 (Leader Epoch):** https://cwiki.apache.org/confluence/display/KAFKA/KIP-320
- **KIP-595 (Log Divergence):** https://cwiki.apache.org/confluence/display/KAFKA/KIP-595

---

**문서 작성일:** 2026-03-23
**Mini-Kafka 버전:** 0.1.0
**Apache Kafka 기준 버전:** 3.7.0

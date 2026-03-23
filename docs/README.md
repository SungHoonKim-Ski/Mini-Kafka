# Mini-Kafka 아키텍처 문서 (Architecture Documentation)

## 개요 (Overview)

이 디렉토리는 Mini-Kafka 프로젝트의 핵심 기능과 내부 동작을 설명하는 상세 기술 문서입니다. 각 문서는 실제 소스 코드를 기반으로 작성되었으며, Mermaid 다이어그램을 포함하고 있습니다.

**문서 특징:**
- 실제 구현을 기반한 정확한 내용
- 한국어 설명 + 영문 기술용어
- Mermaid 플로우차트 및 다이어그램
- 소스 파일 위치 및 줄 번호 참조
- 데이터 구조 및 에러 코드 테이블

## 문서 목록 (Document Index)

### 1. [네트워크 파이프라인](./01-network-pipeline.md)
**Network Pipeline Architecture**

Mini-Kafka의 네트워크 계층을 설명합니다. TCP 연결부터 요청 파싱, 라우팅, 응답 인코딩까지의 전체 흐름을 다룹니다.

**주요 내용:**
- Netty 기반 네트워크 아키텍처
- LengthFieldBasedFrameDecoder 설정
- KafkaRequestDecoder/KafkaResponseEncoder 동작
- 요청/응답 프레임 형식
- RequestHeader 파싱 로직

**관련 파일:**
- `KafkaRequestDecoder.kt`
- `KafkaResponseEncoder.kt`
- `KafkaRequestHandler.kt`
- `KafkaServerBootstrap.kt`
- `RequestHeader.kt`

---

### 2. [API 버전 협상](./02-api-versions.md)
**ApiVersions Negotiation Flow**

클라이언트와 브로커 간의 버전 협상 프로토콜을 설명합니다. 브로커가 지원하는 API 버전 범위를 클라이언트에게 알리는 방식을 다룹니다.

**주요 내용:**
- ApiVersionsHandler 구현
- 버전 범위 검증
- 미지원 버전 처리 (에러 코드 35)
- 버전별 응답 형식

**관련 파일:**
- `ApiVersionsHandler.kt`

---

### 3. [메시지 생산](./03-produce.md)
**Produce Request Flow - Zero-Copy Write Path**

프로듀서가 메시지를 브로커로 전송하는 전체 흐름을 설명합니다. Zero-copy 최적화와 BaseOffset 재기입, 세그먼트 롤링을 다룹니다.

**주요 내용:**
- ProduceHandler 요청 처리
- TopicManager와 LogManager 통합
- RecordBatch 바이트 직접 저장
- BaseOffset 안전한 재기입 (CRC 영향 없음)
- LogSegment 자동 롤링
- RecordBatch 헤더 구조

**관련 파일:**
- `ProduceHandler.kt`
- `Log.kt` (append method)
- `LogSegment.kt`

---

### 4. [메시지 소비](./04-fetch.md)
**Fetch Request Flow - Long-Polling Pattern**

컨슈머가 메시지를 수신하는 전체 흐름을 설명합니다. Long-polling 패턴으로 불필요한 폴링을 줄이는 방식을 다룹니다.

**주요 내용:**
- FetchHandler 비동기 처리
- 데이터 가용성 확인
- Long-polling 구현 (maxWaitMs)
- ScheduledExecutor 활용
- OffsetIndex 기반 빠른 조회
- RecordBatch 스캔

**관련 파일:**
- `FetchHandler.kt`
- `Log.kt` (read method)
- `LogSegment.kt` (read method)

---

### 5. [컨슈머 그룹 코디네이션](./05-consumer-group.md)
**Consumer Group Coordination - Rebalance Protocol**

여러 컨슈머가 협력하여 파티션을 분배받고 메시지를 소비하는 방식을 설명합니다. 상태 머신과 delayed-response 패턴을 다룹니다.

**주요 내용:**
- 그룹 상태 머신 (EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE)
- JoinGroup 프로토콜
- SyncGroup 할당 분배
- Heartbeat 기반 멤버 추적
- LeaveGroup 처리
- OffsetCommit/OffsetFetch
- Delayed-response 패턴 (CompletableFuture)

**관련 파일:**
- `GroupCoordinator.kt`
- `GroupMetadata.kt`

---

### 6. [스토리지 엔진](./06-storage-engine.md)
**Storage Engine - Append-Only Log Architecture**

Mini-Kafka의 영속 저장소 설계를 설명합니다. Append-only log, segment, index 파일의 구조와 동작을 다룹니다.

**주요 내용:**
- Append-only log 기본 원리
- LogSegment와 세그먼트 롤링
- OffsetIndex (sparse index, binary search)
- TimeIndex (timestamp-to-offset mapping)
- Write path (인덱싱, FileChannel.write)
- Read path (OffsetIndex lookup, linear scan)
- RecordBatch 헤더 구조 (61 bytes)
- CRC 계산 (BaseOffset 변경 안전)
- 동시성 제어 (ReentrantReadWriteLock)

**관련 파일:**
- `Log.kt`
- `LogSegment.kt`
- `OffsetIndex.kt`
- `TimeIndex.kt`

---

### 7. [오프셋 관리](./07-offset-management.md)
**Offset Management - ListOffsets, OffsetCommit, OffsetFetch**

오프셋 조회, 저장, 복구의 세 가지 주요 기능을 설명합니다. 타임스탐프 기반 조회와 버전별 차이를 다룹니다.

**주요 내용:**
- ListOffsets 요청 (최신, 가장 오래된, 타임스탐프 기반)
- OffsetCommit (컨슈머 그룹의 현재 위치 저장)
- OffsetFetch (저장된 오프셋 조회)
- 메모리 기반 저장소
- v0-7 vs v8+ 버전 차이
- 특수 타임스탐프 값 (-1, -2)
- OffsetAndMetadata 데이터 구조

**관련 파일:**
- `ListOffsetsHandler.kt`
- `GroupCoordinator.kt` (handleOffsetCommit, handleOffsetFetch)
- `GroupMetadata.kt`

---

### 8. [관리 작업](./08-admin-operations.md)
**Admin Operations - Metadata, CreateTopics, DeleteTopics**

클러스터 관리 기능을 설명합니다. 토픽 생성/삭제, 메타데이터 조회, 자동 토픽 생성 정책을 다룹니다.

**주요 내용:**
- MetadataHandler (토픽/파티션 정보)
- CreateTopicsHandler (토픽 생성, 검증 모드)
- DeleteTopicsHandler (토픽 삭제)
- FindCoordinatorHandler (코디네이터 위치)
- 자동 토픽 생성 (autoCreateTopicsEnable)
- TopicManager 인터페이스
- TopicInfo/PartitionInfo 구조
- 브로커 정보 반환

**관련 파일:**
- `MetadataHandler.kt`
- `CreateTopicsHandler.kt`
- `DeleteTopicsHandler.kt`
- `FindCoordinatorHandler.kt`

---

### 9. [테스트 가이드](./09-testing-guide.md)
**Testing Guide - Unit, Storage, Integration Tests**

Mini-Kafka의 전체 테스트 전략과 실행 방법을 설명합니다. 프로토콜 레이어 단위 테스트부터 실제 Kafka 클라이언트와의 통합 테스트까지 포괄합니다.

**주요 내용:**
- 테스트 구성 및 피라미드 (95+ 테스트)
- 전체 테스트 실행 및 특정 테스트 선택
- 프로토콜 유닛 테스트 (Types, MessageRoundtrip)
- 스토리지 유닛 테스트 (RecordBatch, Log)
- 통합 테스트 (Produce/Consume, Consumer Group, Admin)
- 수동 테스트 (kafka-console-tools, kcat)
- 디버깅 팁 및 자주 발생하는 에러
- CI 통합 (GitHub Actions)

**관련 파일:**
- `test/src/test/kotlin/com/minikafka/protocol/TypesTest.kt`
- `test/src/test/kotlin/com/minikafka/protocol/MessageRoundtripTest.kt`
- `test/src/test/kotlin/com/minikafka/storage/RecordBatchTest.kt`
- `test/src/test/kotlin/com/minikafka/storage/LogTest.kt`
- `test/src/test/kotlin/com/minikafka/integration/ProduceConsumeTest.kt`
- `test/src/test/kotlin/com/minikafka/integration/ConsumerGroupTest.kt`
- `test/src/test/kotlin/com/minikafka/integration/AdminTest.kt`

---

### 10. [Mini-Kafka vs Apache Kafka 비교](./10-kafka-comparison.md)
**Comparison with Apache Kafka - Compatibility & Differences**

Mini-Kafka와 Apache Kafka의 상세한 비교 문서입니다. 프로토콜, 스토리지, 기능 측면에서 동일한 점과 다른 점을 명확히 합니다.

**주요 내용:**
- 와이어 프로토콜 (4-byte framing, API key/version negotiation)
- RecordBatch 바이너리 포맷 (동일한 61-byte magic v2 header)
- Segment 파일 구조 (.log, .index, .timeindex)
- Offset/Time index (sparse index, binary search)
- 컨슈머 그룹 상태 머신 (EMPTY → PREPARING → COMPLETING → STABLE)
- Rebalance 프로토콜 (JoinGroup/SyncGroup, delayed-response)
- Flexible Versions (KIP-482)
- 분산 시스템 vs 단일 브로커 (intentional differences)
- 메타데이터/오프셋 영속성 (in-memory vs persistent)
- 보안, 트랜잭션, 성능 최적화 (intentionally excluded)
- API 버전 호환성 테이블

**관련 파일:**
- `protocol/src/main/kotlin/com/minikafka/protocol/ApiKey.kt`
- `storage/src/main/kotlin/com/minikafka/storage/RecordBatch.kt`
- `storage/src/main/kotlin/com/minikafka/storage/LogSegment.kt`
- `storage/src/main/kotlin/com/minikafka/storage/OffsetIndex.kt`
- `server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`

---

### 11. [빠른 시작 가이드](./QUICKSTART.md)
**Quick Start Guide - 5분 안에 시작하기**

Mini-Kafka를 처음 사용하는 사용자를 위한 단계별 가이드입니다. 설치, 빌드, 실행, 메시지 송수신 방법을 다룹니다.

**주요 내용:**
- 요구사항 확인
- 빌드 및 실행
- 메시지 송수신 (3가지 방법: kcat, console tools, Java/Kotlin 코드)
- 토픽 관리
- 컨슈머 그룹 실습
- 설정 옵션
- 테스트 실행
- FAQ 및 문제 해결

**대상:**
- Mini-Kafka 처음 사용자
- 빠르게 시작하고 싶은 개발자
- 기능을 테스트하고 싶은 사용자

---

## 퀵 스타트 (Quick Navigation)

### 처음 사용하는 경우

1. **[빠른 시작 가이드](./QUICKSTART.md)** - 5분 안에 시작하기
   - 빌드, 실행, 메시지 송수신
   - 3가지 클라이언트 방법 (kcat, console tools, 코드)
   - FAQ 및 문제 해결

### 프로토콜 흐름 학습 순서

1. **네트워킹 기초:** [01-network-pipeline.md](./01-network-pipeline.md) - 요청/응답이 어떻게 전송되는가
2. **API 협상:** [02-api-versions.md](./02-api-versions.md) - 클라이언트-서버 호환성
3. **메시지 저장:** [03-produce.md](./03-produce.md) - 데이터를 어디에 저장하는가
4. **메시지 조회:** [04-fetch.md](./04-fetch.md) - 데이터를 어떻게 읽는가
5. **스토리지 상세:** [06-storage-engine.md](./06-storage-engine.md) - 저장소의 내부 구조
6. **오프셋 관리:** [07-offset-management.md](./07-offset-management.md) - 재시작 후 위치 복구
7. **그룹 코디네이션:** [05-consumer-group.md](./05-consumer-group.md) - 여러 컨슈머 협력
8. **관리 기능:** [08-admin-operations.md](./08-admin-operations.md) - 클러스터 관리

### 특정 기능 학습

- **메시지 프로듀싱만 알고 싶으면:** [03-produce.md](./03-produce.md) + [01-network-pipeline.md](./01-network-pipeline.md)
- **메시지 컨슈밍만 알고 싶으면:** [04-fetch.md](./04-fetch.md) + [07-offset-management.md](./07-offset-management.md)
- **스토리지 상세를 알고 싶으면:** [06-storage-engine.md](./06-storage-engine.md)
- **그룹 코디네이션을 알고 싶으면:** [05-consumer-group.md](./05-consumer-group.md)

### 테스트 작성 및 실행

- **[테스트 가이드](./09-testing-guide.md)** - 95+ 테스트 구성, 실행, 작성 방법

---

## 다이어그램 타입 (Diagram Types)

### flowchart (graph TD/LR)
프로세스 흐름, 요청 처리 과정 등을 시각화합니다.
- 예: Produce 요청 처리, Fetch 데이터 읽기

### sequenceDiagram
여러 참여자 간의 상호작용과 시간 순서를 보여줍니다.
- 예: Client ↔ Broker 간의 ApiVersions 교환, 그룹 rebalance

### stateDiagram-v2
상태 전이를 나타냅니다.
- 예: 컨슈머 그룹의 상태 머신 (EMPTY → PREPARING_REBALANCE → ...)

---

## 핵심 개념 (Key Concepts)

### Append-Only Log
모든 데이터는 순차적으로만 추가되며, 절대 덮어쓰지 않습니다.

### Segment Rolling
로그 파일이 일정 크기를 초과하면 새 segment가 생성되고, 이전 segment는 읽기용으로만 유지됩니다.

### Sparse Index
모든 레코드를 인덱싱하지 않고, 일정 간격(예: 4KB)마다만 인덱스 항목을 기록하여 메모리 효율을 높입니다.

### Long-Polling
데이터가 없을 때 클라이언트를 무한 대기하지 않고, maxWaitMs 시간까지만 대기한 후 응답합니다.

### Delayed-Response Pattern (Purgatory)
JoinGroup/SyncGroup 같은 요청은 모든 참여자가 준비될 때까지 응답을 지연하는 CompletableFuture 패턴을 사용합니다.

### Zero-Copy Write
RecordBatch 바이트를 중간에 디코딩하지 않고 바로 로그 파일에 기입합니다.

---

## 성능 최적화 (Performance Optimizations)

1. **NIO FileChannel:** 메모리 맵핑 대신 FileChannel 사용
2. **Sparse Indexing:** O(log n) 인덱스 조회 + O(1) 선형 스캔
3. **Read-Write Lock:** 동시 읽기 허용
4. **Batch Operations:** 여러 배치를 한 번에 읽기
5. **Zero-Copy:** 직렬화 오버헤드 제거

---

## 제약사항 (Limitations)

Mini-Kafka는 단일 브로커만 지원합니다:
- 복제(Replication) 없음
- 파티션 리더샤프 없음
- ISR(In-Sync Replicas)는 항상 현재 브로커만 포함
- 오프셋은 메모리에만 저장 (재시작 시 손실)

---

## 소스 코드 위치 (Source Code Locations)

```
kafka/
├── server/src/main/kotlin/com/minikafka/server/
│   ├── handler/          # 요청 핸들러들
│   ├── coordinator/      # 컨슈머 그룹 코디네이션
│   ├── network/          # 네트워크 계층
│   └── topic/            # 토픽 관리
├── storage/src/main/kotlin/com/minikafka/storage/
│   ├── Log.kt            # 로그 클래스
│   ├── LogSegment.kt     # 세그먼트
│   ├── OffsetIndex.kt    # 오프셋 인덱스
│   └── TimeIndex.kt      # 타임스탐프 인덱스
└── protocol/src/main/kotlin/com/minikafka/protocol/
    ├── header/           # 요청/응답 헤더
    └── message/          # 메시지 정의
```

---

## 기여 가이드 (Contributing)

이 문서를 수정할 때는:

1. **소스 코드와 일치시키세요:** 다이어그램과 설명이 실제 구현을 반영해야 합니다
2. **다이어그램은 정확해야 합니다:** Mermaid 문법을 검증하고, 로직이 올바른지 확인하세요
3. **버전 번호를 포함하세요:** 구현이 변경되면 문서도 업데이트하세요
4. **한국어+영어를 사용하세요:** 설명은 한국어, 기술용어는 영어 또는 영어 약자 사용

---

---

## 문서 목록 요약 (Document Summary)

| 문서 | 대상 | 난이도 | 시간 |
|------|------|--------|------|
| [QUICKSTART.md](./QUICKSTART.md) | 모든 사용자 | 초급 | 5분 |
| [00-architecture.md](./00-architecture.md) | 개발자 | 중급 | 20분 |
| [01-network-pipeline.md](./01-network-pipeline.md) | 네트워킹 관심층 | 고급 | 15분 |
| [02-api-versions.md](./02-api-versions.md) | 프로토콜 구현자 | 고급 | 10분 |
| [03-produce.md](./03-produce.md) | 저장소 엔지니어 | 고급 | 15분 |
| [04-fetch.md](./04-fetch.md) | 저장소 엔지니어 | 고급 | 15분 |
| [05-consumer-group.md](./05-consumer-group.md) | 코디네이션 엔지니어 | 고급 | 20분 |
| [06-storage-engine.md](./06-storage-engine.md) | 저장소 엔지니어 | 고급 | 25분 |
| [07-offset-management.md](./07-offset-management.md) | 프로토콜 구현자 | 중급 | 10분 |
| [08-admin-operations.md](./08-admin-operations.md) | 관리 기능 구현자 | 중급 | 10분 |
| [09-testing-guide.md](./09-testing-guide.md) | 테스트 작성자 | 중급 | 15분 |
| [10-kafka-comparison.md](./10-kafka-comparison.md) | 아키텍처 비교자 | 중급 | 20분 |

---

**문서 생성일:** 2026-03-23
**Mini-Kafka 버전:** 0.1.0
**총 문서:** 12개 (아키텍처 8개 + 비교 문서 + 시작 가이드 + 테스트 가이드)
**Mermaid 다이어그램:** 15개 포함

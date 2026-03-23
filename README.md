# Mini-Kafka

Kotlin으로 만든 **Apache Kafka 와이어 프로토콜 호환** 단일 브로커입니다.
실제 Kafka 클라이언트(kafka-clients 3.0~3.7, kcat, librdkafka)가 그대로 접속할 수 있습니다.

---

## Quick Start

### 요구사항

- **JDK 21+**

### 1. 빌드

```bash
./gradlew build
```

### 2. 실행

```bash
./gradlew :rest-proxy:run
```

이 명령 하나로 **Kafka 브로커(9092)** + **REST API 서버(8080)** 가 동시에 시작됩니다.

```
Mini-Kafka broker started on localhost:9092
REST Proxy started on http://localhost:8080
```

### 3. API 문서 확인

브라우저에서 Swagger UI를 열면 모든 API를 바로 테스트할 수 있습니다:

> **http://localhost:8080/swagger**

### 4. curl로 테스트

```bash
# 헬스체크
curl localhost:8080/health

# 토픽 생성
curl -X POST localhost:8080/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "my-topic", "partitions": 3}'

# 메시지 보내기
curl -X POST localhost:8080/topics/my-topic/messages \
  -H "Content-Type: application/json" \
  -d '{"key": "user-1", "value": "hello kafka"}'

# 메시지 읽기
curl localhost:8080/topics/my-topic/messages?limit=10

# 토픽 목록
curl localhost:8080/topics

# 토픽 삭제
curl -X DELETE localhost:8080/topics/my-topic
```

### 5. Kafka 네이티브 클라이언트로도 접속 가능

브로커가 9092 포트에서 Kafka 바이너리 프로토콜을 제공하므로, 실제 Kafka 도구도 그대로 동작합니다:

```bash
# kcat (brew install kcat)
echo "hello" | kcat -P -b localhost:9092 -t my-topic
kcat -C -b localhost:9092 -t my-topic -o beginning

# kafka-console-tools
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic my-topic
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic my-topic --from-beginning

# Kotlin/Java 코드
val producer = KafkaProducer<String, String>(props)  // bootstrap.servers=localhost:9092
producer.send(ProducerRecord("my-topic", "key", "value")).get()
```

---

## 토픽 관리

```bash
# 토픽 생성 (3 파티션)
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic my-topic --partitions 3

# 토픽 목록
kafka-topics.sh --bootstrap-server localhost:9092 --list

# 토픽 상세
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic my-topic

# 토픽 삭제
kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic my-topic
```

---

## 컨슈머 그룹

여러 컨슈머를 같은 그룹으로 시작하면 파티션이 자동 분배됩니다:

```bash
# 터미널 1
kcat -C -b localhost:9092 -t my-topic -G my-group -o beginning

# 터미널 2
kcat -C -b localhost:9092 -t my-topic -G my-group -o beginning

# 터미널 3 - 메시지 전송 → 두 컨슈머에 분배됨
echo -e "msg-0\nmsg-1\nmsg-2\nmsg-3" | kcat -P -b localhost:9092 -t my-topic
```

---

## 설정 옵션

```bash
./gradlew :rest-proxy:run --args="--broker-port 9093 --http-port 8081 --data-dir /tmp/my-kafka-data"
```

| 옵션 | 기본값 | 설명 |
|------|--------|------|
| `--broker-port` | `9092` | Kafka 바이너리 프로토콜 포트 |
| `--http-port` | `8080` | REST API / Swagger UI 포트 |
| `--data-dir` | `/tmp/mini-kafka-logs` | 로그 파일 저장 경로 |

---

## 테스트

```bash
# 전체 (100개)
./gradlew :test:test

# 프로토콜 코덱만
./gradlew :test:test --tests "com.minikafka.protocol.*"

# 스토리지만
./gradlew :test:test --tests "com.minikafka.storage.*"

# 통합 테스트만
./gradlew :test:test --tests "com.minikafka.integration.*"
```

---

## 핵심 구현 코드 가이드

Kafka가 내부적으로 어떻게 동작하는지 궁금하다면, 아래 파일들을 순서대로 읽어보세요.

### 1. Kafka 바이너리 프로토콜 — "클라이언트가 어떻게 접속하는가"

| 파일 | 핵심 내용 |
|------|----------|
| [`ApiKey.kt`](protocol/src/main/kotlin/com/minikafka/protocol/ApiKey.kt) | 16개 API 정의. 각 API의 버전 범위와 flexible 여부가 여기서 결정됨 |
| [`KafkaReadable.kt`](protocol/src/main/kotlin/com/minikafka/protocol/types/KafkaReadable.kt) | Kafka 바이너리 읽기. legacy(int16) vs compact(varint) 두 인코딩 방식 |
| [`RequestHeader.kt`](protocol/src/main/kotlin/com/minikafka/protocol/header/RequestHeader.kt) | 요청 헤더 파싱. apiKey+version으로 헤더 버전을 자동 결정하는 로직 |
| [`ApiVersionsHandler.kt`](server/src/main/kotlin/com/minikafka/server/handler/ApiVersionsHandler.kt) | **가장 먼저 읽을 파일.** 모든 클라이언트가 첫 번째로 보내는 요청. 미지원 버전도 v0 포맷으로 응답해야 함 |

### 2. 스토리지 엔진 — "메시지가 디스크에 어떻게 저장되는가"

| 파일 | 핵심 내용 |
|------|----------|
| [`RecordBatch.kt`](storage/src/main/kotlin/com/minikafka/storage/RecordBatch.kt) | RecordBatch 61-byte 헤더 레이아웃. BaseOffset 재작성이 CRC에 영향 없는 이유 |
| [`LogSegment.kt`](storage/src/main/kotlin/com/minikafka/storage/LogSegment.kt) | 단일 세그먼트 파일 관리 (.log + .index + .timeindex). append와 read의 실제 I/O |
| [`Log.kt`](storage/src/main/kotlin/com/minikafka/storage/Log.kt) | 파티션별 로그. **오프셋 할당 → BaseOffset 재작성 → 세그먼트 롤링** 전체 흐름 |
| [`OffsetIndex.kt`](storage/src/main/kotlin/com/minikafka/storage/OffsetIndex.kt) | Sparse offset index. MappedByteBuffer로 O(log n) 이진 탐색 |

### 3. Produce/Fetch — "메시지가 어떻게 오고 가는가"

| 파일 | 핵심 내용 |
|------|----------|
| [`ProduceHandler.kt`](server/src/main/kotlin/com/minikafka/server/handler/ProduceHandler.kt) | Producer 요청 처리. RecordBatch를 **거의 제로카피로 디스크에 append** |
| [`FetchHandler.kt`](server/src/main/kotlin/com/minikafka/server/handler/FetchHandler.kt) | Consumer 요청 처리. 데이터 없으면 **maxWaitMs만큼 대기** (Purgatory 패턴) |
| [`MetadataHandler.kt`](server/src/main/kotlin/com/minikafka/server/handler/MetadataHandler.kt) | 클러스터/토픽 메타데이터 응답. 클라이언트가 어떤 파티션의 리더가 누구인지 알아내는 방법 |

### 4. 컨슈머 그룹 — "여러 Consumer가 어떻게 파티션을 나누는가"

| 파일 | 핵심 내용 |
|------|----------|
| [`GroupCoordinator.kt`](server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt) | **핵심 파일.** 상태 머신(EMPTY→PREPARING→COMPLETING→STABLE), 리밸런스 트리거, 지연 응답 |
| [`GroupMetadata.kt`](server/src/main/kotlin/com/minikafka/server/coordinator/GroupMetadata.kt) | 그룹 상태 컨테이너. 멤버 목록, generation, pending futures, 커밋된 오프셋 |
| [`JoinGroupHandler.kt`](server/src/main/kotlin/com/minikafka/server/handler/JoinGroupHandler.kt) | JoinGroup 비동기 처리. 모든 멤버가 모일 때까지 응답을 홀드하는 패턴 |

### 5. 네트워크 — "TCP 바이트가 어떻게 핸들러까지 도달하는가"

| 파일 | 핵심 내용 |
|------|----------|
| [`KafkaServerBootstrap.kt`](server/src/main/kotlin/com/minikafka/server/network/KafkaServerBootstrap.kt) | Netty 파이프라인 구성. LengthFieldBasedFrameDecoder → Decoder → Handler → Encoder |
| [`KafkaRequestDecoder.kt`](server/src/main/kotlin/com/minikafka/server/network/KafkaRequestDecoder.kt) | TCP 바이트 → KafkaRequest 변환. 헤더 파싱 후 body를 raw ByteBuf로 전달 |
| [`RequestRouter.kt`](server/src/main/kotlin/com/minikafka/server/handler/RequestRouter.kt) | API key로 핸들러 디스패치 + 버전 체크 |
| [`BrokerServer.kt`](server/src/main/kotlin/com/minikafka/server/BrokerServer.kt) | 모든 컴포넌트 조립. 15개 핸들러 등록, 서버 시작/종료 |

---

## 프로젝트 구조

```
mini-kafka/
├── protocol/       와이어 프로토콜 코덱 (16개 API, legacy+flexible 인코딩)
├── storage/        스토리지 엔진 (append-only log, segment, offset/time index)
├── server/         브로커 서버 (Netty TCP, 15 핸들러, 컨슈머 그룹 코디네이터)
├── app/            CLI 진입점 (Main.kt)
├── rest-proxy/     HTTP REST Proxy (Ktor, Swagger UI)
├── test/           유닛 + 통합 테스트 (100개)
└── docs/           아키텍처 문서 + flowchart (12개 파일, 15+ 다이어그램)
```

## 지원 API (16개)

| 카테고리 | API |
|---------|-----|
| Core | ApiVersions, Metadata |
| Data | Produce, Fetch, ListOffsets |
| Consumer Group | FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch |
| Admin | CreateTopics, DeleteTopics, DescribeGroups, ListGroups |

---

## 문서

| 문서 | 내용 |
|------|------|
| [전체 아키텍처](docs/00-architecture.md) | 시스템 설계, 모듈 구조, ADR |
| [네트워크 파이프라인](docs/01-network-pipeline.md) | Netty 파이프라인 |
| [API 버전 협상](docs/02-api-versions.md) | 클라이언트-브로커 프로토콜 |
| [메시지 생산](docs/03-produce.md) | Produce 흐름 (제로카피) |
| [메시지 소비](docs/04-fetch.md) | Fetch + long-polling |
| [컨슈머 그룹](docs/05-consumer-group.md) | 상태 머신 + 리밸런스 |
| [스토리지 엔진](docs/06-storage-engine.md) | 세그먼트, 인덱스 |
| [오프셋 관리](docs/07-offset-management.md) | ListOffsets, Commit, Fetch |
| [관리 작업](docs/08-admin-operations.md) | CreateTopics, DeleteTopics |
| [테스트 가이드](docs/09-testing-guide.md) | 테스트 작성/실행/디버깅 |
| [Kafka 비교](docs/10-kafka-comparison.md) | Mini-Kafka vs Apache Kafka |

---

## Apache Kafka와의 차이

**동일:** 와이어 프로토콜, RecordBatch 포맷, 세그먼트 파일 구조, 컨슈머 그룹 상태 머신, Flexible Versions (KIP-482)

**미지원:** 클러스터링, 리플리케이션, 트랜잭션, SASL/SSL, Log Compaction, KRaft/ZooKeeper

상세 비교: [docs/10-kafka-comparison.md](docs/10-kafka-comparison.md)

---

## FAQ

**Q: 실제 Kafka 클라이언트로 접속이 안 돼요**
A: 브로커 실행 여부 확인 → `nc -zv localhost 9092`

**Q: 브로커 재시작하면 데이터가 유지되나요?**
A: 로그 파일(메시지)은 유지, 컨슈머 오프셋/토픽 메타데이터는 인메모리라 초기화됨

**Q: 여러 브로커를 실행할 수 있나요?**
A: 단일 브로커만 지원. 클러스터링은 미구현

---

## Tech Stack

- **Kotlin** + JDK 21
- **Netty** — TCP 서버 (Kafka 바이너리 프로토콜)
- **Ktor** — HTTP REST Proxy
- **kafka-clients 3.7.0** — 통합 테스트

---

**버전:** 0.1.0

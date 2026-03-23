# Mini-Kafka

Kotlin으로 만든 **Apache Kafka 와이어 프로토콜 호환** 단일 브로커입니다.
실제 Kafka 클라이언트(kafka-clients 3.0~3.7, kcat, librdkafka)가 그대로 접속할 수 있습니다.

---

## Quick Start

### 요구사항

- **JDK 21+**
- (선택) kcat (`brew install kcat`)

### 1. 빌드

```bash
./gradlew build
```

### 2. 브로커 시작

```bash
./gradlew :app:run
```

```
Mini-Kafka broker started on localhost:9092
```

### 3. 메시지 보내기/받기

**kcat 사용:**

```bash
# 보내기
echo "hello mini-kafka" | kcat -P -b localhost:9092 -t my-topic

# 받기
kcat -C -b localhost:9092 -t my-topic -o beginning
```

**kafka-console-tools 사용:**

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic my-topic
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic my-topic --from-beginning --group my-group
```

**Kotlin 코드:**

```kotlin
val props = Properties().apply {
    put("bootstrap.servers", "localhost:9092")
    put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
}
val producer = KafkaProducer<String, String>(props)
producer.send(ProducerRecord("my-topic", "key1", "hello kafka")).get()
producer.close()
```

---

## REST Proxy (HTTP/JSON API)

Kafka 바이너리 프로토콜 대신 HTTP로 테스트하고 싶다면:

```bash
./gradlew :rest-proxy:run
```

브로커(9092)와 HTTP 서버(8080)가 동시에 시작됩니다.

**Swagger UI:** http://localhost:8080/swagger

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
./gradlew :app:run --args="--host 0.0.0.0 --port 9093 --data-dir /tmp/my-kafka-data"
```

| 옵션 | 기본값 | 설명 |
|------|--------|------|
| `--host` | `localhost` | 바인드 호스트 |
| `--port` | `9092` | Kafka 프로토콜 포트 |
| `--data-dir` | `/tmp/mini-kafka-logs` | 로그 파일 저장 경로 |

REST Proxy 옵션:

```bash
./gradlew :rest-proxy:run --args="--broker-port 9092 --http-port 8080 --data-dir /tmp/my-kafka-data"
```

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

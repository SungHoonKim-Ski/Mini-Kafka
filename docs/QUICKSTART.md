# 빠른 시작 가이드 (Quick Start Guide)

Mini-Kafka를 5분 안에 시작하는 가이드입니다. 실제 Apache Kafka 클라이언트와 호환되는 단일 브로커 메시지 큐를 로컬에서 실행할 수 있습니다.

---

## 1. 요구사항

- **JDK 21 이상**
- **Git**
- (선택) **Apache Kafka 바이너리** (console tools 사용 시)
- (선택) **kcat** (간단한 테스트용)

**버전 확인:**

```bash
java -version
# openjdk version "21.0.1" 2023-10-17
```

---

## 2. 빌드

```bash
# 저장소 클론
git clone https://github.com/yourusername/mini-kafka.git
cd mini-kafka

# 빌드
./gradlew build
```

**예상 시간:** 2-3분

**성공 출력:**
```
BUILD SUCCESSFUL in 2m 30s
```

---

## 3. 브로커 시작

```bash
./gradlew :app:run
```

**예상 출력:**
```
Mini-Kafka broker started on localhost:9092
```

**주의:** 종료하려면 `Ctrl+C`를 누르세요. 그러면 정상 종료 메시지가 출력됩니다:
```
Shutting down Mini-Kafka broker...
```

---

## 4. 메시지 보내기 및 받기 (3가지 방법)

별도의 터미널 창을 열어서 아래 예제를 실행하세요. (브로커는 계속 실행 중)

### 방법 1: kcat 사용 (가장 간단)

**kcat 설치:**

```bash
# macOS
brew install kcat

# Ubuntu/Debian
apt-get install kafkacat

# CentOS/RHEL
yum install kafkacat
```

**메시지 보내기:**

```bash
echo "hello mini-kafka" | kcat -P -b localhost:9092 -t my-topic
```

**메시지 받기 (처음부터):**

```bash
kcat -C -b localhost:9092 -t my-topic -o beginning
```

**출력:**
```
hello mini-kafka
```

**메시지 여러 개 보내기:**

```bash
cat <<EOF | kcat -P -b localhost:9092 -t my-topic -K ':'
key1:message1
key2:message2
key3:message3
EOF
```

---

### 방법 2: kafka-console-producer/consumer

**Apache Kafka 바이너리 다운로드:**

```bash
# https://kafka.apache.org/downloads에서 다운로드 (3.7.0 권장)
tar -xzf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0
export KAFKA_HOME=$(pwd)
```

**메시지 보내기:**

```bash
$KAFKA_HOME/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-topic
```

**대화형 입력:**
```
> hello mini-kafka
> second message
> third message
```

종료: `Ctrl+C`

**메시지 받기:**

```bash
$KAFKA_HOME/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-topic \
  --from-beginning \
  --group my-consumer-group
```

**출력:**
```
hello mini-kafka
second message
third message
```

---

### 방법 3: Java/Kotlin 코드

**Maven/Gradle 의존성:**

```gradle
dependencies {
    implementation("org.apache.kafka:kafka-clients:3.7.0")
}
```

**Producer 코드:**

```kotlin
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import java.util.Properties

fun main() {
    val props = Properties().apply {
        put("bootstrap.servers", "localhost:9092")
        put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
        put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    }

    val producer = KafkaProducer<String, String>(props)

    producer.send(ProducerRecord("my-topic", "key1", "value1")).get()
    producer.send(ProducerRecord("my-topic", "key2", "value2")).get()

    producer.close()
    println("Messages sent!")
}
```

**Consumer 코드:**

```kotlin
import org.apache.kafka.clients.consumer.KafkaConsumer
import java.time.Duration
import java.util.Properties

fun main() {
    val props = Properties().apply {
        put("bootstrap.servers", "localhost:9092")
        put("group.id", "my-consumer-group")
        put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        put("auto.offset.reset", "earliest")
    }

    val consumer = KafkaConsumer<String, String>(props)
    consumer.subscribe(listOf("my-topic"))

    for (record in consumer.poll(Duration.ofSeconds(10))) {
        println("${record.key()}: ${record.value()}")
    }

    consumer.close()
}
```

---

## 5. 토픽 관리

### 토픽 생성

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create \
  --topic my-topic \
  --partitions 3 \
  --replication-factor 1
```

**출력:**
```
Created topic my-topic.
```

### 토픽 목록 확인

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

**출력:**
```
__consumer_offsets
my-topic
```

### 토픽 상세 정보

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe \
  --topic my-topic
```

**출력:**
```
Topic: my-topic	TopicId: xxxx	PartitionCount: 3	ReplicationFactor: 1	Configs:
	Topic: my-topic	Partition: 0	Leader: 0	Replicas: 0	Isr: 0
	Topic: my-topic	Partition: 1	Leader: 0	Replicas: 0	Isr: 0
	Topic: my-topic	Partition: 2	Leader: 0	Replicas: 0	Isr: 0
```

### 토픽 삭제

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete \
  --topic my-topic
```

---

## 6. 컨슈머 그룹 확인

여러 컨슈머를 같은 그룹으로 시작하면 파티션이 자동으로 분배됩니다.

**터미널 1 - 컨슈머 1:**

```bash
kcat -C -b localhost:9092 -t my-topic -G my-group -o beginning
```

**터미널 2 - 컨슈머 2:**

```bash
kcat -C -b localhost:9092 -t my-topic -G my-group -o beginning
```

**터미널 3 - 메시지 전송:**

```bash
# 메시지 0, 2는 컨슈머 1에게
# 메시지 1, 3은 컨슈머 2에게 분배됨
kcat -P -b localhost:9092 -t my-topic <<EOF
msg-0
msg-1
msg-2
msg-3
EOF
```

각 컨슈머가 할당받은 파티션에서만 메시지를 받는 것을 볼 수 있습니다.

---

## 7. 설정 옵션

### 브로커 시작 시 옵션

```bash
./gradlew :app:run --args="--host 0.0.0.0 --port 9093 --data-dir /tmp/my-kafka-data"
```

**설정 옵션:**

| 옵션 | 기본값 | 설명 |
|------|--------|------|
| `--host` | `localhost` | 바인드 호스트 주소 |
| `--port` | `9092` | 바인드 포트 |
| `--data-dir` | `/tmp/mini-kafka-logs` | 로그 파일 저장 디렉토리 |

**예제:**

```bash
# 모든 인터페이스에서 수신
./gradlew :app:run --args="--host 0.0.0.0 --port 9092"

# 커스텀 데이터 디렉토리
./gradlew :app:run --args="--data-dir /var/lib/mini-kafka"

# 조합
./gradlew :app:run --args="--host 0.0.0.0 --port 9093 --data-dir /tmp/kafka-data-node2"
```

---

## 8. 테스트 실행

### 전체 테스트

```bash
./gradlew :test:test
```

**예상 결과:**
```
BUILD SUCCESSFUL in 45s
95 tests passed
```

### 특정 테스트만 실행

```bash
# 통합 테스트만
./gradlew :test:test --tests "*.integration.*"

# 프로토콜 테스트만
./gradlew :test:test --tests "*.protocol.*"
```

더 많은 정보는 [테스트 가이드](./09-testing-guide.md)를 참조하세요.

---

## 9. 다음 단계

### Mini-Kafka의 내부 구조 이해하기

아키텍처 문서들을 순서대로 읽으세요:

1. **[네트워크 파이프라인](./01-network-pipeline.md)** - 요청/응답이 어떻게 전송되는가
2. **[API 버전 협상](./02-api-versions.md)** - 클라이언트-서버 호환성
3. **[메시지 생산](./03-produce.md)** - 데이터를 어디에 저장하는가
4. **[메시지 소비](./04-fetch.md)** - 데이터를 어떻게 읽는가
5. **[스토리지 엔진](./06-storage-engine.md)** - 저장소의 내부 구조
6. **[컨슈머 그룹](./05-consumer-group.md)** - 여러 컨슈머 협력
7. **[오프셋 관리](./07-offset-management.md)** - 재시작 후 위치 복구
8. **[관리 기능](./08-admin-operations.md)** - 토픽 생성/삭제

### 새 API 핸들러 추가하기

`server/src/main/kotlin/com/minikafka/server/handler/` 디렉토리를 참고하여 새 핸들러를 추가할 수 있습니다.

### 스토리지 커스터마이징

`storage/src/main/kotlin/com/minikafka/storage/` 디렉토리의 `Log`, `LogSegment`, `OffsetIndex` 클래스를 수정하여 저장소 동작을 커스터마이징할 수 있습니다.

---

## 10. FAQ

### Q: 실제 Kafka 클라이언트로 접속이 안돼요

**A:** 다음을 확인하세요:
1. 브로커가 실행 중인가? (`./gradlew :app:run`)
2. 포트가 맞는가? (기본: 9092)
3. 방화벽이 포트를 차단하지 않는가? (`lsof -i :9092`)

```bash
# 연결 테스트
nc -zv localhost 9092
# Connection to localhost port 9092 [tcp/*] succeeded!
```

### Q: 브로커 재시작하면 데이터가 유지돼요?

**A:** 부분적으로 유지됩니다:
- **로그 파일 (메시지)**: 유지됨 (디스크에 저장)
- **컨슈머 오프셋**: 유지 안 됨 (메모리만 사용)
- **토픽 메타데이터**: 유지 안 됨 (메모리만 사용)

`--data-dir` 옵션으로 다른 디렉토리를 사용하면 메시지는 보존됩니다.

### Q: 여러 브로커를 실행할 수 있나요?

**A:** Mini-Kafka는 **단일 브로커만 지원**합니다. 클러스터링은 구현되지 않았습니다.

### Q: 메시지 복제(Replication)를 지원하나요?

**A:** 아니요. Mini-Kafka는 단일 브로커이므로 복제가 없습니다. 교육용으로 설계되었습니다.

### Q: 메시지가 없을 때 컨슈머는 어떻게 되나요?

**A:** `maxWaitMs` 시간 동안 대기한 후 빈 응답을 반환합니다 (기본: 500ms).

```bash
# timeout을 길게 설정하여 기다리기
kcat -C -b localhost:9092 -t my-topic -o beginning -s 5000
```

### Q: 실제 Apache Kafka와 뭐가 다른가요?

**A:** 제약사항:

| 기능 | Apache Kafka | Mini-Kafka |
|------|-------------|-----------|
| 클러스터링 | 지원 | 미지원 |
| 복제 | 지원 | 미지원 |
| 트랜잭션 | 지원 | 미지원 |
| 인증/권한 | 지원 | 미지원 |
| 스트림 처리 | 지원 (Kafka Streams) | 미지원 |
| 프로토콜 호환성 | - | 3.0~3.7 호환 |

---

## 11. 포트 충돌 해결

다른 애플리케이션이 포트 9092를 사용 중이라면:

**포트 확인:**

```bash
lsof -i :9092
# COMMAND   PID   USER  FD  TYPE DEVICE SIZE/OFF NODE NAME
# java    12345  user   42u IPv4     ...        localhost:9092
```

**다른 포트로 시작:**

```bash
./gradlew :app:run --args="--port 9093"
```

**클라이언트도 다른 포트 지정:**

```bash
kcat -C -b localhost:9093 -t my-topic
```

---

## 12. 로깅 활성화

디버깅을 위해 로깅을 활성화할 수 있습니다:

```bash
export KAFKA_HEAP_OPTS="-Dlog4j.configuration=file:///path/to/log4j.properties"
./gradlew :app:run
```

또는 브로커 실행 후 `src/main/resources/logback.xml` 수정 후 재시작.

---

## 13. 성능 팁

### Producer 최적화

```bash
# 배치 처리로 처리량 증가
cat <<EOF | kcat -P -b localhost:9092 -t perf-test -l 1000
$(for i in {1..10000}; do echo "message-$i"; done)
EOF
```

### Consumer 최적화

```bash
# 대량 소비
kcat -C -b localhost:9092 -t perf-test -o beginning -X queued.min.messages=100
```

---

## 14. 문제 해결

### 브로커가 시작되지 않음

```bash
# 에러 메시지 확인
./gradlew :app:run 2>&1 | head -20

# Java 버전 확인
java -version
# JDK 21 이상이어야 함
```

### 메시지를 보낼 수 없음

```bash
# 브로커 연결 확인
nc -zv localhost 9092

# 클라이언트 로그 확인
kcat -C -b localhost:9092 -t my-topic -d debug
```

### 메시지를 받을 수 없음

```bash
# 토픽 존재 확인
kafka-topics.sh --bootstrap-server localhost:9092 --list

# 토픽 상세 확인
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic my-topic
```

---

## 15. 정리 및 재시작

### 모든 데이터 삭제

```bash
# 브로커 종료 (Ctrl+C)

# 데이터 디렉토리 삭제
rm -rf /tmp/mini-kafka-logs

# 재시작
./gradlew :app:run
```

### 특정 토픽만 삭제

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete \
  --topic my-topic
```

---

## 리소스

- **[전체 아키텍처](./00-architecture.md)** - 시스템 설계 상세
- **[테스트 가이드](./09-testing-guide.md)** - 테스트 작성 및 실행
- **[소스 코드](../server/src/main/kotlin/com/minikafka/)** - 구현 상세

---

**마지막 업데이트:** 2026-03-23
**Mini-Kafka 버전:** 0.1.0

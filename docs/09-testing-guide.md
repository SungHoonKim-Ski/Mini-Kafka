# 테스트 가이드 (Testing Guide)

## 1. 테스트 개요

Mini-Kafka는 다층 테스트 구조로 설계되었습니다. 프로토콜 레이어의 직렬화/역직렬화 정확성부터 실제 Kafka 클라이언트와의 통합 테스트까지 포괄합니다.

**전체 테스트 구성:**

| 카테고리 | 클래스 | 테스트 수 | 위치 |
|---------|--------|---------|------|
| 프로토콜 - Types | TypesTest | 47 | `protocol/` |
| 프로토콜 - Message | MessageRoundtripTest | 10 | `protocol/` |
| 스토리지 - RecordBatch | RecordBatchTest | 15 | `storage/` |
| 스토리지 - Log | LogTest | 13 | `storage/` |
| 통합 - Produce/Consume | ProduceConsumeTest | 2 | `integration/` |
| 통합 - Consumer Group | ConsumerGroupTest | 4 | `integration/` |
| 통합 - Admin | AdminTest | 4 | `integration/` |
| **합계** | **7개 클래스** | **95+** | |

**테스트 피라미드:**

```
         ┌─────────────────────────┐
         │   통합 테스트 (10개)    │  ← Kafka 클라이언트로 엔드-투-엔드 검증
         ├─────────────────────────┤
         │   스토리지 유닛 (28개)  │  ← Log, Segment, Index 단위 테스트
         ├─────────────────────────┤
         │   프로토콜 유닛 (57개)  │  ← 직렬화/역직렬화 정확성
         └─────────────────────────┘
```

---

## 2. 테스트 실행 방법

### 2.1 전체 테스트 실행

```bash
./gradlew :test:test
```

**예상 출력:**
```
> Task :test:test

... (테스트 실행 중)

BUILD SUCCESSFUL in 45s
95 actionable tasks, 95 executed
```

### 2.2 특정 테스트 클래스만 실행

```bash
# 프로토콜 types 테스트만
./gradlew :test:test --tests "com.minikafka.protocol.TypesTest"

# 통합 produce/consume 테스트만
./gradlew :test:test --tests "com.minikafka.integration.ProduceConsumeTest"

# 스토리지 로그 테스트만
./gradlew :test:test --tests "com.minikafka.storage.LogTest"
```

### 2.3 특정 테스트 메서드만 실행

```bash
# int32 라운드트립 테스트만
./gradlew :test:test --tests "com.minikafka.protocol.TypesTest.int32*"

# 메시지 생산 및 소비 테스트만
./gradlew :test:test --tests "com.minikafka.integration.ProduceConsumeTest.produce*"
```

### 2.4 테스트 결과 리포트

테스트 완료 후 HTML 리포트 생성:

```bash
# HTML 리포트 위치
open test/build/reports/tests/test/index.html
```

리포트에는 다음 정보가 포함됩니다:
- 전체 성공/실패율
- 실패한 테스트의 stack trace
- 각 클래스별 실행 시간
- 패키지별 분류

---

## 3. 테스트 카테고리 상세

### 3.1 프로토콜 유닛 테스트 (57개)

#### **TypesTest (47개)** - `test/src/test/kotlin/com/minikafka/protocol/TypesTest.kt`

Kafka 프로토콜의 모든 primitive type에 대한 라운드트립 테스트입니다. 각 타입을 Netty ByteBuf에 기록한 후 다시 읽어서 값이 일치하는지 확인합니다.

**테스트하는 타입:**

| 타입 | 예제 | 엣지 케이스 |
|------|------|---------|
| **int8** | 42, -1 | MIN_VALUE (-128), MAX_VALUE (127) |
| **int16** | 1000, -1 | MIN_VALUE, MAX_VALUE |
| **int32** | 100,000, -42 | MIN_VALUE, MAX_VALUE |
| **int64** | 999,999,999L | MIN_VALUE, MAX_VALUE |
| **boolean** | true, false | |
| **unsigned varint** | 0, 127, 128, 16383, 16384 | 1바이트, 2바이트, 3바이트 경계 |
| **zigzag varint** | 0, -1, 1, -64, 64 | 음수 압축 |
| **zigzag varlong** | 0, -1, 1, MIN/MAX | 64비트 음수 |
| **legacy string** | "hello", "" | null, empty, UTF-8 |
| **compact string** (flexible) | "hello" | 길이 varint 인코딩 |
| **legacy bytes** | [1,2,3], [] | null, empty |
| **compact bytes** | [1,2,3] | 길이 varint 인코딩 |
| **tagged fields** | key=1, value=5 | 빈 tagged fields |

**테스트 패턴:**

```kotlin
@Test
fun `int32 roundtrip positive value`() {
    val buf = Unpooled.buffer()
    KafkaWritable(buf).writeInt32(100_000)
    assertEquals(100_000, KafkaReadable(buf).readInt32())
}
```

모든 타입에 대해:
1. 새로운 ByteBuf 생성
2. KafkaWritable로 값 기록
3. 버퍼 포인터 리셋 (자동)
4. KafkaReadable로 값 읽기
5. 원본과 비교

#### **MessageRoundtripTest (10개)** - `test/src/test/kotlin/com/minikafka/protocol/MessageRoundtripTest.kt`

각 API의 응답 메시지를 직렬화/역직렬화하여 정확성을 확인합니다.

**테스트하는 메시지 (버전별):**

| API | 버전 | 주요 필드 |
|-----|------|---------|
| **ApiVersionsResponse** | v0, v3 | errorCode, apiKeys, throttleTimeMs (v3) |
| **MetadataResponse** | v1, v9 | brokers, topics, clusterId (v1), controllerId (v9) |
| **ProduceResponse** | v2, v9 | topicResponses, throttleTimeMs (v2) |
| **FetchResponse** | v4, v12 | responses, throttleTimeMs |
| **ListOffsetsResponse** | v1, v7 | responses, throttleTimeMs |

**테스트 패턴:**

```kotlin
@Test
fun `ApiVersionsResponse v0 writes errorCode and api key list`() {
    val response = ApiVersionsResponse(errorCode = 0, apiKeys = listOf(...))
    val buf = Unpooled.buffer()
    response.writeTo(KafkaWritable(buf), version = 0)

    // 수동으로 바이트 파싱하여 필드 검증
    val r = KafkaReadable(buf)
    assertEquals(0.toShort(), r.readInt16())       // errorCode
    assertEquals(1, r.readInt32())                  // array length
    assertEquals(18.toShort(), r.readInt16())       // apiKey
    assertEquals(0, buf.readableBytes())           // 남은 바이트 없음
}
```

---

### 3.2 스토리지 유닛 테스트 (28개)

#### **RecordBatchTest (15개)** - `test/src/test/kotlin/com/minikafka/storage/RecordBatchTest.kt`

Kafka RecordBatch 헤더의 각 필드를 개별적으로 테스트합니다.

**RecordBatch 헤더 구조 (61 바이트):**

```
Offset  Field                  Type    Bytes
──────────────────────────────────────────────
0-7     BaseOffset             int64   8
8-11    BatchLength            int32   4
12-15   PartitionLeaderEpoch   int32   4
16      Magic                  int8    1
17-20   CRC                    int32   4
21-22   Attributes             int16   2
23-26   LastOffsetDelta        int32   4
27-34   FirstTimestamp         int64   8
35-42   MaxTimestamp           int64   8
43-50   ProducerId             int64   8
51-52   ProducerEpoch          int16   2
53-56   BaseSequence           int32   4
57-60   RecordCount            int32   4
```

**테스트 목록:**

| 필드 | 테스트 | 목적 |
|------|--------|------|
| **BaseOffset** | readBaseOffset, writeBaseOffset, roundtrip | 오프셋 할당 검증 |
| **BatchLength** | 읽기/쓰기 | 배치 크기 계산 정확성 |
| **RecordCount** | 읽기/쓰기 | 배치 내 레코드 개수 |
| **Timestamps** | FirstTimestamp, MaxTimestamp | 타임스탐프 기반 조회 |
| **ProducerId** | 읽기/쓰기 | Idempotent producer 추적 |

**테스트 코드:**

```kotlin
@Test
fun `readBaseOffset returns written value`() {
    val bytes = buildHeader(baseOffset = 42L)
    assertEquals(42L, RecordBatch.readBaseOffset(bytes))
}
```

#### **LogTest (13개)** - `test/src/test/kotlin/com/minikafka/storage/LogTest.kt`

Log 클래스의 append/read 라운드트립, 오프셋 할당, LEO(Log End Offset), 세그먼트 롤링을 테스트합니다.

**주요 테스트:**

| 테스트 | 설명 |
|--------|------|
| `logStartOffset returns 0 for empty log` | 빈 로그의 시작 오프셋 |
| `logEndOffset returns 0 for empty log` | 빈 로그의 끝 오프셋 |
| `first append returns base offset 0` | 첫 배치는 오프셋 0부터 시작 |
| `second append base offset equals first batch record count` | 오프셋 연속성 검증 |
| `append assigns sequential offsets within batch` | 배치 내 레코드 오프셋 |
| `read returns all appended batches` | 읽기 일관성 |
| `read with offset in middle of batch` | 부분 읽기 |
| `read returns empty when offset beyond LEO` | 범위 외 읽기 |
| `append rolls segment when size exceeds threshold` | 세그먼트 자동 롤링 |
| `close flushes segment and closes files` | 리소스 정리 |

**사용 패턴:**

```kotlin
@BeforeEach
fun setup() {
    tempDir = File(System.getProperty("java.io.tmpdir"), "log-test-${System.currentTimeMillis()}")
    tempDir.mkdirs()
    log = Log(tempDir, LogConfig())
}

@Test
fun `append assigns sequential offsets`() {
    val batch1 = makeRecordBatch(recordCount = 3)
    val batch2 = makeRecordBatch(recordCount = 1)

    val offset1 = log.append(batch1)  // 0
    val offset2 = log.append(batch2)  // 3

    assertEquals(0L, offset1)
    assertEquals(3L, offset2)
    assertEquals(4L, log.logEndOffset())
}
```

---

### 3.3 통합 테스트 (10개)

#### **ProduceConsumeTest (2개)** - `test/src/test/kotlin/com/minikafka/integration/ProduceConsumeTest.kt`

실제 Apache Kafka 클라이언트를 사용하여 메시지 produce → consume 흐름을 검증합니다.

**테스트 포트:** `19092`

**포트 충돌 방지:** 각 통합 테스트는 다른 포트를 사용합니다.

**테스트:**

| 테스트 | 설명 |
|--------|------|
| `produce and consume messages` | 10개 메시지 생산→소비 |
| `produce to specific partition` | 특정 파티션으로 생산 |

**코드 예시:**

```kotlin
@BeforeAll
fun setup() {
    val config = BrokerConfig(port = 19092, dataDir = "/tmp/mini-kafka-test-...")
    server = BrokerServer(config)
    server.start()
    Thread.sleep(1000)  // 서버 시작 대기
}

private fun createProducer(): KafkaProducer<String, String> {
    val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092")
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.ACKS_CONFIG, "1")
        put(ProducerConfig.RETRIES_CONFIG, 0)
    }
    return KafkaProducer(props)
}

@Test
fun `produce and consume messages`() {
    createProducer().use { producer ->
        for (i in 0 until 10) {
            val record = ProducerRecord(topic, "key-$i", "value-$i")
            producer.send(record).get()
        }
    }

    createConsumer("test-group-1").use { consumer ->
        consumer.subscribe(listOf(topic))
        val received = mutableListOf<String>()

        while (received.size < 10) {
            val records = consumer.poll(Duration.ofMillis(1000))
            for (record in records) {
                received.add(record.value())
            }
        }

        assertEquals(10, received.size)
    }
}
```

#### **ConsumerGroupTest (4개)** - `test/src/test/kotlin/com/minikafka/integration/ConsumerGroupTest.kt`

컨슈머 그룹 리밸런싱 시나리오를 테스트합니다.

**테스트 포트:** `19093`

**브로커 설정:**
- `numPartitions: 3` (리밸런싱 분배 테스트용)
- `groupInitialRebalanceDelayMs: 2000` (멤버 재가입 대기)

**테스트 시나리오:**

| 테스트 | 설명 |
|--------|------|
| `two consumers in same group balance partitions` | 2개 컨슈머, 3개 파티션 분배 |
| `consumer leaving group triggers rebalance` | 컨슈머 이탈 후 재분배 |
| `rejoin after network partition` | 네트워크 복구 후 재가입 |
| `offset commit and fetch` | 오프셋 저장/복구 |

#### **AdminTest (4개)** - `test/src/test/kotlin/com/minikafka/integration/AdminTest.kt`

관리 작업(토픽 생성/삭제) 검증합니다.

**테스트 포트:** `19094`

**테스트:**

| 테스트 | 설명 |
|--------|------|
| `CreateTopics succeeds for new topic` | 토픽 생성 성공 |
| `CreateTopics fails for existing topic` | 중복 생성 거부 |
| `DeleteTopics succeeds` | 토픽 삭제 성공 |
| `ListTopics returns all topics` | 토픽 목록 조회 |

**코드 패턴:**

```kotlin
@BeforeAll
fun setup() {
    val config = BrokerConfig(port = 19094, dataDir = "/tmp/...", autoCreateTopicsEnable = true)
    server = BrokerServer(config)
    server.start()
    Thread.sleep(1000)
}

@Test
fun `CreateTopics succeeds for new topic`() {
    val topicName = "admin-create-${System.currentTimeMillis()}"
    createAdminClient().use { admin ->
        val result = admin.createTopics(listOf(NewTopic(topicName, 1, 1)))
        result.all().get(15, TimeUnit.SECONDS)

        val topics = admin.listTopics().names().get(10, TimeUnit.SECONDS)
        assertTrue(topics.contains(topicName))
    }
}
```

---

## 4. 테스트 작성 가이드

### 4.1 유닛 테스트 추가 시 (프로토콜/스토리지)

**1. Unpooled.buffer() 사용법:**

```kotlin
import io.netty.buffer.Unpooled
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

@Test
fun `mytype roundtrip`() {
    val buf = Unpooled.buffer()
    KafkaWritable(buf).writeMyType(value)

    // 버퍼 포인터가 자동으로 리셋됨
    assertEquals(expectedValue, KafkaReadable(buf).readMyType())
}
```

**2. 엣지 케이스 항상 테스트:**

```kotlin
@Test
fun `mytype handles MIN and MAX`() {
    val buf = Unpooled.buffer()
    val w = KafkaWritable(buf)
    w.writeMyType(MyType.MIN_VALUE)
    w.writeMyType(MyType.MAX_VALUE)

    val r = KafkaReadable(buf)
    assertEquals(MyType.MIN_VALUE, r.readMyType())
    assertEquals(MyType.MAX_VALUE, r.readMyType())
}
```

**3. 배열/컬렉션의 경우:**

```kotlin
@Test
fun `array of types roundtrip`() {
    val buf = Unpooled.buffer()
    val w = KafkaWritable(buf)

    w.writeInt32(3)  // array length
    w.writeInt32(10)
    w.writeInt32(20)
    w.writeInt32(30)

    val r = KafkaReadable(buf)
    val len = r.readInt32()
    assertEquals(3, len)
    assertEquals(listOf(10, 20, 30), (0 until len).map { r.readInt32() })
}
```

### 4.2 통합 테스트 추가 시

**1. BrokerServer 시작/종료 패턴:**

```kotlin
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MyIntegrationTest {
    private lateinit var server: BrokerServer
    private val port = 19095  // 사용 가능한 포트 선택
    private val dataDir = "/tmp/mini-kafka-test-${System.currentTimeMillis()}"

    @BeforeAll
    fun setup() {
        val config = BrokerConfig(
            port = port,
            dataDir = dataDir,
            numPartitions = 3,
            autoCreateTopicsEnable = true
        )
        server = BrokerServer(config)
        server.start()
        Thread.sleep(1500)  // 서버 완전 시작 대기
    }

    @AfterAll
    fun teardown() {
        server.shutdown()
        File(dataDir).deleteRecursively()
    }
}
```

**2. KafkaProducer/Consumer 생성 패턴:**

```kotlin
private fun createProducer(): KafkaProducer<String, String> {
    val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:$port")
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.ACKS_CONFIG, "1")
        put(ProducerConfig.RETRIES_CONFIG, 0)
        put(ProducerConfig.LINGER_MS_CONFIG, 0)
    }
    return KafkaProducer(props)
}

private fun createConsumer(groupId: String): KafkaConsumer<String, String> {
    val props = Properties().apply {
        put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:$port")
        put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
        put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
        put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
        put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
        put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000")
        put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000")
    }
    return KafkaConsumer(props)
}

@Test
fun `my integration test`() {
    createProducer().use { producer ->
        producer.send(ProducerRecord(topic, "key", "value")).get()
    }

    createConsumer("test-group").use { consumer ->
        consumer.subscribe(listOf(topic))
        val records = consumer.poll(Duration.ofSeconds(5))
        assertEquals(1, records.count())
    }
}
```

**3. 타임아웃 설정:**

```kotlin
@Timeout(60, unit = TimeUnit.SECONDS)
class MyIntegrationTest {
    // 테스트는 최대 60초 내에 완료되어야 함
}
```

### 4.3 새 API 핸들러 테스트 추가 시

**1. MockRequestContext 사용:**

```kotlin
import com.minikafka.server.handler.YourNewHandler
import io.netty.buffer.Unpooled

@Test
fun `YourNewHandler processes request correctly`() {
    val handler = YourNewHandler(yourDependency)

    // 요청 바이트 구성
    val reqBuf = Unpooled.buffer()
    val w = KafkaWritable(reqBuf)
    w.writeInt32(correlationId)
    w.writeString("clientId")
    // ... 나머지 요청 필드

    // 핸들러 호출
    val responseFuture = handler.handle(reqBuf, version = 1)

    // 응답 검증
    val respBuf = responseFuture.get() as ByteBuf
    val r = KafkaReadable(respBuf)
    assertEquals(expectedErrorCode, r.readInt16())
    // ... 나머지 응답 필드
}
```

---

## 5. 수동 테스트 (kafka-console-tools)

### 5.1 브로커 시작

```bash
./gradlew :app:run
```

**예상 출력:**
```
Shutting down Mini-Kafka broker...
Mini-Kafka broker started on localhost:9092
```

### 5.2 kafka-console-producer.sh로 메시지 보내기

Kafka 바이너리 다운로드:
```bash
# https://kafka.apache.org/downloads에서 다운로드
tar -xzf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0
```

메시지 생산:
```bash
bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-topic \
  --property "parse.key=true" \
  --property "key.separator=:"
```

**대화형 입력:**
```
key1:value1
key2:value2
key3:value3
^C
```

### 5.3 kafka-console-consumer.sh로 메시지 받기

```bash
bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-topic \
  --from-beginning \
  --group my-consumer-group
```

**출력:**
```
value1
value2
value3
```

### 5.4 kafka-topics.sh로 토픽 관리

```bash
# 토픽 생성
bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic my-topic \
  --partitions 3 \
  --replication-factor 1

# 토픽 목록
bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list

# 토픽 상세 정보
bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic my-topic

# 토픽 삭제
bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --delete \
  --topic my-topic
```

### 5.5 kcat (kafkacat)으로 테스트

kcat 설치:
```bash
# macOS
brew install kcat

# Linux
apt-get install kafkacat
```

메시지 생산:
```bash
echo "hello mini-kafka" | kcat -P -b localhost:9092 -t my-topic
```

메시지 소비 (처음부터):
```bash
kcat -C -b localhost:9092 -t my-topic -o beginning
```

메시지 소비 (특정 그룹):
```bash
kcat -C -b localhost:9092 -t my-topic -G my-group
```

---

## 6. 디버깅 팁

### 6.1 로깅 활성화

`src/main/resources/logback.xml` 수정:

```xml
<!-- DEBUG 모드로 변경 -->
<root level="DEBUG">
    <appender-ref ref="CONSOLE" />
</root>

<!-- 특정 패키지만 DEBUG -->
<logger name="com.minikafka.server.handler" level="DEBUG" />
<logger name="com.minikafka.storage" level="DEBUG" />
```

### 6.2 Netty 로깅 활성화

Netty 내부 동작 추적:

```xml
<logger name="io.netty" level="DEBUG" />
```

### 6.3 자주 발생하는 에러

| 에러 | 원인 | 해결 |
|------|------|------|
| `TimeoutException` | 클라이언트 대기 시간 초과 | 브로커 시작 확인, 헤더 파싱 에러 확인 |
| `BufferUnderflowException` | 버퍼가 예상보다 짧음 | 응답 인코딩 확인, 버전별 필드 누락 확인 |
| `UNSUPPORTED_VERSION (35)` | 지원하지 않는 API 버전 | `ApiVersionsHandler`의 버전 범위 확인 |
| `NOT_COORDINATOR (16)` | 그룹 코디네이터 찾기 실패 | `FindCoordinatorHandler` 구현 확인 |
| `Port already in use` | 포트 충돌 | 다른 포트 사용하거나 프로세스 종료 |

### 6.4 성능 프로파일링

JVM 플래그로 실행:

```bash
./gradlew :app:run -Dcom.sun.management.jmxremote
```

JProfiler, YourKit 등의 프로파일러 연결 가능

---

## 7. CI 통합 (GitHub Actions)

`.github/workflows/test.yml`:

```yaml
name: Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-java@v3
        with:
          java-version: '21'
          distribution: 'corretto'
      - run: ./gradlew :test:test
```

---

## 8. 테스트 작성 체크리스트

새 테스트를 작성할 때:

- [ ] 테스트 이름이 명확한가? (`fun \`should do something\`()`)
- [ ] 정상 경로를 테스트했는가?
- [ ] 엣지 케이스를 테스트했는가? (empty, null, min/max)
- [ ] 에러 경로를 테스트했는가?
- [ ] 다른 테스트와 독립적인가?
- [ ] 타이밍 이슈가 없는가? (비동기 작업의 경우 적절한 대기)
- [ ] 리소스가 정리되는가? (BeforeEach/AfterEach)
- [ ] 임시 데이터가 제거되는가? (`deleteRecursively()`)

---

**마지막 업데이트:** 2026-03-23
**Mini-Kafka 버전:** 0.1.0

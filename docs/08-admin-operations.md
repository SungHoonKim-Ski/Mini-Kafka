# 관리 작업 (Admin Operations)

## 개요 (Overview)

Mini-Kafka의 관리 작업은 토픽 생성, 삭제, 메타데이터 조회 등의 클러스터 관리 기능을 제공합니다. 이 작업들은 일반 메시지 프로듀싱/컨슈밍 경로와 분리되어 있습니다.

**지원하는 관리 API:**
1. **Metadata:** 토픽/파티션 메타데이터 조회
2. **CreateTopics:** 토픽 생성
3. **DeleteTopics:** 토픽 삭제
4. **FindCoordinator:** 그룹 코디네이터 위치 조회

## Metadata 흐름 (Metadata Flow)

```mermaid
graph TD
    START["Client MetadataRequest<br/>(topics, allowAutoCreate)"]
    PARSE["Parse MetadataRequest"]
    ALLTOPICS{"requestedTopics<br/>== null?"}

    ALLMODE["Return all topics"]
    SELECTMODE["Return specific topics"]

    ALLLOOP["topicManager.allTopics()"]
    SELECTLOOP["For each topic in request"]

    CHECKEXIST["Topic exists?"]
    AUTOCREATE["allowAutoCreate &&<br/>autoCreateTopicsEnable?"]
    CREATE["topicManager.getOrCreateTopic<br/>(topicName, numPartitions)"]
    UNKNOWN["Return UNKNOWN_TOPIC_OR_PARTITION"]
    BUILD["Build TopicMetadata<br/>(partitions, error)"]

    BROKERINFO["Get broker info<br/>(nodeId, host, port)"]
    RESP["Build MetadataResponse<br/>(brokers, topics)"]
    SEND["Send to client"]

    START --> PARSE
    PARSE --> ALLTOPICS

    ALLTOPICS -->|null| ALLMODE
    ALLTOPICS -->|specified| SELECTMODE

    ALLMODE --> ALLLOOP
    SELECTMODE --> SELECTLOOP

    ALLLOOP --> BUILD
    SELECTLOOP --> CHECKEXIST

    CHECKEXIST -->|No| AUTOCREATE
    CHECKEXIST -->|Yes| BUILD

    AUTOCREATE -->|Yes| CREATE
    AUTOCREATE -->|No| UNKNOWN

    CREATE --> BUILD
    UNKNOWN --> BUILD

    BUILD --> BROKERINFO
    BROKERINFO --> RESP
    RESP --> SEND
```

## MetadataResponse 구조 (Response Structure)

```
MetadataResponse:
├── throttleTimeMs: int32 (v3+)
├── brokers: array[BrokerMetadata]
│   ├── nodeId: int32
│   ├── host: string
│   ├── port: int32
│   └── rack: string (v1+)
├── clusterId: string (v2+)
├── controllerId: int32 (v1+)
└── topics: array[TopicMetadata]
    ├── errorCode: int16
    ├── name: string
    ├── isInternal: boolean (v1+)
    └── partitions: array[PartitionMetadata]
        ├── errorCode: int16
        ├── partitionIndex: int32
        ├── leaderId: int32
        ├── leaderEpoch: int32 (v7+)
        ├── replicaNodes: array[int32]
        ├── isrNodes: array[int32]
        └── offlineReplicas: array[int32]
```

## MetadataHandler 상세 (Handler Details)

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/MetadataHandler.kt`

```kotlin
class MetadataHandler(
    private val config: BrokerConfig,
    private val topicManager: TopicManager
) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.METADATA

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion

        val readable = KafkaReadable(request.body)
        val metadataRequest = MetadataRequest.readFrom(readable, version)

        // 브로커 정보
        val broker = MetadataResponse.BrokerMetadata(
            nodeId = config.nodeId,
            host = config.host,
            port = config.port
        )

        // 토픽 정보 수집
        val requestedTopics = metadataRequest.topics
        val topicMetadatas: List<MetadataResponse.TopicMetadata> = when {
            requestedTopics == null -> {
                // 모든 토픽 반환
                topicManager.allTopics().values.map { buildTopicMetadata(it) }
            }
            else -> {
                // 특정 토픽만 반환
                requestedTopics.mapNotNull { requestTopic ->
                    val name = requestTopic.name ?: return@mapNotNull null
                    val topicInfo = topicManager.getTopic(name)
                        ?: if (config.autoCreateTopicsEnable && metadataRequest.allowAutoTopicCreation) {
                            // 자동 생성 시도
                            topicManager.getOrCreateTopic(name, config.numPartitions)
                        } else {
                            // 토픽 없음 → 에러 응답
                            return@mapNotNull MetadataResponse.TopicMetadata(
                                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code,
                                name = name,
                                partitions = emptyList()
                            )
                        }
                    buildTopicMetadata(topicInfo)
                }
            }
        }

        val response = MetadataResponse(
            brokers = listOf(broker),
            clusterId = "mini-kafka-cluster",
            controllerId = config.nodeId,
            topics = topicMetadatas
        )

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }

    private fun buildTopicMetadata(topicInfo: TopicInfo): MetadataResponse.TopicMetadata {
        val partitions = topicInfo.partitions.values.map { partition ->
            MetadataResponse.PartitionMetadata(
                errorCode = ErrorCode.NONE.code,
                partitionIndex = partition.index,
                leaderId = partition.leaderId,
                leaderEpoch = partition.leaderEpoch,
                replicaNodes = listOf(0),  // Single broker
                isrNodes = listOf(0),       // All replicas in-sync
                offlineReplicas = emptyList()
            )
        }
        return MetadataResponse.TopicMetadata(
            errorCode = ErrorCode.NONE.code,
            name = topicInfo.name,
            isInternal = topicInfo.isInternal,
            partitions = partitions
        )
    }
}
```

## CreateTopics 흐름 (CreateTopics Flow)

```mermaid
graph TD
    START["Client CreateTopicsRequest<br/>(topics, validateOnly)"]
    PARSE["Parse CreateTopicsRequest"]
    FOREACH["For each topic"]

    VALIDATE["validateOnly flag set?"]
    VALRESP["Return success response<br/>(no action)"]

    CHECK["Topic already exists?"]
    EXISTS["Return TOPIC_ALREADY_EXISTS"]
    NOTEXIST["Create topic"]

    CREATE["topicManager.getOrCreateTopic<br/>(topicName, numPartitions)"]
    SUCCESS["Return success response"]

    BUILD["Build CreateTopicsResponse<br/>(all results)"]
    SEND["Send to client"]

    START --> PARSE
    PARSE --> FOREACH
    FOREACH --> VALIDATE

    VALIDATE -->|Yes| VALRESP
    VALIDATE -->|No| CHECK

    CHECK -->|Yes| EXISTS
    CHECK -->|No| NOTEXIST

    NOTEXIST --> CREATE
    CREATE --> SUCCESS

    VALRESP --> BUILD
    EXISTS --> BUILD
    SUCCESS --> BUILD
    BUILD --> SEND
```

## CreateTopicsHandler 상세 (Handler Details)

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/CreateTopicsHandler.kt`

```kotlin
class CreateTopicsHandler(private val topicManager: TopicManager) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.CREATE_TOPICS

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion

        val readable = KafkaReadable(request.body)
        val createRequest = CreateTopicsRequest.readFrom(readable, version)

        val results = createRequest.topics.map { topic ->
            if (createRequest.validateOnly) {
                // 검증만 수행 (실제 생성 안 함)
                CreateTopicsResponse.CreatableTopicResult(
                    name = topic.name,
                    errorCode = ErrorCode.NONE.code,
                    numPartitions = topic.numPartitions,
                    replicationFactor = topic.replicationFactor
                )
            } else if (topicManager.getTopic(topic.name) != null) {
                // 토픽 이미 존재
                CreateTopicsResponse.CreatableTopicResult(
                    name = topic.name,
                    errorCode = ErrorCode.TOPIC_ALREADY_EXISTS.code,
                    errorMessage = "Topic '${topic.name}' already exists."
                )
            } else {
                // 토픽 생성
                val numPartitions = if (topic.numPartitions > 0) topic.numPartitions else 1
                topicManager.getOrCreateTopic(topic.name, numPartitions)
                CreateTopicsResponse.CreatableTopicResult(
                    name = topic.name,
                    errorCode = ErrorCode.NONE.code,
                    numPartitions = numPartitions,
                    replicationFactor = topic.replicationFactor
                )
            }
        }

        val response = CreateTopicsResponse(topics = results)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}
```

## DeleteTopics 흐름 (DeleteTopics Flow)

```mermaid
graph TD
    START["Client DeleteTopicsRequest<br/>(topicNames)"]
    PARSE["Parse DeleteTopicsRequest"]
    FOREACH["For each topicName"]

    DELETE["topicManager.deleteTopic<br/>(topicName)"]
    DELETED{"Deletion<br/>successful?"}
    SUCCESS["Return success<br/>(NONE)"]
    UNKNOWN["Return error<br/>(UNKNOWN_TOPIC_OR_PARTITION)"]

    BUILD["Build DeleteTopicsResponse<br/>(all results)"]
    SEND["Send to client"]

    START --> PARSE
    PARSE --> FOREACH
    FOREACH --> DELETE

    DELETE --> DELETED
    DELETED -->|Yes| SUCCESS
    DELETED -->|No| UNKNOWN

    SUCCESS --> BUILD
    UNKNOWN --> BUILD
    BUILD --> SEND
```

## DeleteTopicsHandler 상세 (Handler Details)

**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/handler/DeleteTopicsHandler.kt`

```kotlin
class DeleteTopicsHandler(private val topicManager: TopicManager) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.DELETE_TOPICS

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        val header = request.header
        val version = header.apiVersion

        val readable = KafkaReadable(request.body)
        val deleteRequest = DeleteTopicsRequest.readFrom(readable, version)

        val results = deleteRequest.topicNames.map { name ->
            val deleted = topicManager.deleteTopic(name)
            DeleteTopicsResponse.DeletableTopicResult(
                name = name,
                errorCode = if (deleted) ErrorCode.NONE.code else ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code
            )
        }

        val response = DeleteTopicsResponse(responses = results)

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}
```

## TopicManager 인터페이스 (TopicManager Interface)

```kotlin
interface TopicManager {
    fun getTopic(name: String): TopicInfo?

    fun allTopics(): Map<String, TopicInfo>

    fun getOrCreateTopic(name: String, numPartitions: Int): TopicInfo

    fun deleteTopic(name: String): Boolean
}
```

## TopicInfo 데이터 구조 (TopicInfo Data Structure)

```kotlin
data class TopicInfo(
    val name: String,
    val isInternal: Boolean = false,
    val partitions: Map<Int, PartitionInfo>
)

data class PartitionInfo(
    val index: Int,
    val leaderId: Int,
    val leaderEpoch: Int
)
```

## FindCoordinator 흐름 (FindCoordinator Flow)

```mermaid
graph TD
    START["Client FindCoordinatorRequest<br/>(groupId / transactionId)"]
    PARSE["Parse request"]

    HASH["Hash key (groupId/txnId)<br/>mod numBrokers"]
    ASSIGNbroker["Assign broker<br/>(always broker 0)"]

    RESP["Build FindCoordinatorResponse<br/>(nodeId, host, port)"]
    SEND["Send to client"]

    START --> PARSE
    PARSE --> HASH
    HASH --> ASSIGNBROKER
    ASSIGNBROKER --> RESP
    RESP --> SEND
```

## FindCoordinatorHandler 상세 (Handler Details)

Mini-Kafka에서는 항상 단일 브로커만 존재하므로, FindCoordinator는 항상 현재 브로커 정보를 반환합니다.

```kotlin
class FindCoordinatorHandler(
    private val config: BrokerConfig
) : RequestHandler {

    override val apiKey: ApiKey = ApiKey.FIND_COORDINATOR

    override fun handle(request: KafkaRequest, ctx: RequestContext): KafkaResponse {
        // Mini-Kafka는 단일 브로커 → 항상 현재 브로커 반환
        val response = FindCoordinatorResponse(
            throttleTimeMs = 0,
            errorCode = ErrorCode.NONE.code,
            nodeId = config.nodeId,
            host = config.host,
            port = config.port
        )

        return buildResponse(header.correlationId, responseHeaderVersion) { writable ->
            response.writeTo(writable, version)
        }
    }
}
```

## 자동 토픽 생성 (Auto Topic Creation)

Metadata, Produce 요청에서 자동 토픽 생성이 발생할 수 있습니다:

**조건:**
1. `config.autoCreateTopicsEnable = true`
2. 토픽이 존재하지 않음
3. 클라이언트가 `allowAutoTopicCreation = true` (Metadata) 또는 기본값 (Produce)

**파티션 수:** `config.numPartitions` 사용 (기본값: 1)

### MetadataHandler에서의 자동 생성
```kotlin
val topicInfo = topicManager.getTopic(name)
    ?: if (config.autoCreateTopicsEnable && metadataRequest.allowAutoTopicCreation) {
        topicManager.getOrCreateTopic(name, config.numPartitions)
    } else {
        // 에러 반환
    }
```

### ProduceHandler에서의 자동 생성
```kotlin
val topicExists = topicManager.getTopic(topicName) != null
if (!topicExists) {
    if (config.autoCreateTopicsEnable) {
        topicManager.getOrCreateTopic(topicName, config.numPartitions)
    } else {
        // 에러 반환
    }
}
```

## 에러 코드 (Error Codes)

| 에러 | 의미 |
|------|------|
| `NONE` (0) | 성공 |
| `UNKNOWN_TOPIC_OR_PARTITION` (3) | 토픽/파티션 미존재 |
| `TOPIC_ALREADY_EXISTS` (36) | 토픽 이미 존재 (CreateTopics) |
| `INVALID_REQUEST` (42) | 요청 형식 오류 |

## 설정 옵션 (Configuration Options)

**파일:** BrokerConfig

| 옵션 | 타입 | 기본값 | 설명 |
|------|------|-------|------|
| `autoCreateTopicsEnable` | boolean | true | 토픽 자동 생성 활성화 |
| `numPartitions` | int | 1 | 자동 생성 시 기본 파티션 수 |
| `nodeId` | int | 0 | 브로커 ID |
| `host` | string | "localhost" | 브로커 호스트 |
| `port` | int | 9092 | 브로커 포트 |

## 제약사항 (Limitations)

Mini-Kafka 단일 브로커 구현의 특징:

1. **단일 브로커:** 모든 토픽-파티션은 이 브로커에만 존재
2. **복제 없음:** `replicationFactor`는 무시됨 (항상 1)
3. **ISR:** In-Sync Replicas는 항상 \[0\] (현재 브로커)
4. **리더십:** 모든 파티션의 리더는 nodeId 0
5. **클러스터:** 클러스터 ID는 고정값 "mini-kafka-cluster"

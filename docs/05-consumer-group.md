# 컨슈머 그룹 코디네이션 (Consumer Group Coordination)

## 개요 (Overview)

Mini-Kafka의 컨슈머 그룹 코디네이션은 여러 클라이언트가 하나의 그룹으로 협력하여 파티션을 분배받고, 메시지를 소비하며, 오프셋을 관리하는 메커니즘을 제공합니다.

**핵심 개념:**
- **Group State Machine:** 그룹은 명확한 상태를 따릅니다 (EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE)
- **Delayed-Response Pattern:** 모든 멤버가 준비될 때까지 응답을 지연합니다
- **Generation ID:** 각 rebalance 후 증가하는 ID로 stale 요청 감지

## 그룹 상태 머신 (Group State Machine)

```mermaid
stateDiagram-v2
    [*] --> EMPTY

    EMPTY --> PREPARING_REBALANCE: JoinGroup request<br/>(1st member)

    PREPARING_REBALANCE --> PREPARING_REBALANCE: JoinGroup request<br/>(more members)

    PREPARING_REBALANCE --> COMPLETING_REBALANCE: Rebalance timer fired<br/>initNextGeneration()

    COMPLETING_REBALANCE --> COMPLETING_REBALANCE: SyncGroup waiting<br/>(leader sends assignments)

    COMPLETING_REBALANCE --> STABLE: All members synced<br/>assignments distributed

    STABLE --> STABLE: Heartbeat OK

    STABLE --> PREPARING_REBALANCE: LeaveGroup OR<br/>Member timeout OR<br/>JoinGroup during STABLE

    PREPARING_REBALANCE --> EMPTY: All members left

    COMPLETING_REBALANCE --> PREPARING_REBALANCE: JoinGroup arrives<br/>during sync phase

    COMPLETING_REBALANCE --> EMPTY: All members left

    STABLE --> EMPTY: All members left

    EMPTY --> DEAD: Group cleanup

    PREPARING_REBALANCE --> DEAD: Group cleanup

    COMPLETING_REBALANCE --> DEAD: Group cleanup

    STABLE --> DEAD: Group cleanup
```

## 전체 Rebalance 흐름 (Full Rebalance Flow)

```mermaid
sequenceDiagram
    participant C1 as Client1<br/>(Member)
    participant C2 as Client2<br/>(Member)
    participant Broker as GroupCoordinator

    Note over C1,Broker: Phase 1: Discovery
    C1->>Broker: FindCoordinator(groupId)
    Broker-->>C1: Coordinator host:port

    Note over C1,Broker: Phase 2: JoinGroup (Generation 0)
    C1->>Broker: JoinGroup v0<br/>(wait for others)
    activate Broker
    Broker->>Broker: Group EMPTY→PREPARING_REBALANCE<br/>pendingJoinFutures[C1]=future

    C2->>Broker: JoinGroup v0<br/>(wait for others)
    Broker->>Broker: pendingJoinFutures[C2]=future<br/>Still waiting...

    Broker->>Broker: Rebalance timer fires<br/>(groupInitialRebalanceDelayMs)
    Broker->>Broker: triggerRebalance()<br/>initNextGeneration() → gen=1

    Broker-->>C1: JoinGroupResponse<br/>(gen=1, leader=C1, memberList=[C1,C2])
    Broker-->>C2: JoinGroupResponse<br/>(gen=1, leader=C1, memberList=[])

    deactivate Broker

    Note over C1,Broker: Phase 3: SyncGroup (Leader assigns)
    C1->>Broker: SyncGroup gen=1<br/>(assignments: C1→[P0], C2→[P1])
    activate Broker
    Broker->>Broker: Group COMPLETING_REBALANCE→STABLE<br/>Store assignments

    Broker-->>C1: SyncGroupResponse<br/>(assignment=[P0])
    C2->>Broker: SyncGroup gen=1<br/>(no assignments)
    Broker-->>C2: SyncGroupResponse<br/>(assignment=[P1])
    deactivate Broker

    Note over C1,Broker: Phase 4: Heartbeat Loop (STABLE)
    loop Every heartbeatIntervalMs
        C1->>Broker: Heartbeat gen=1
        Broker->>Broker: Check state=STABLE<br/>gen match
        Broker-->>C1: Heartbeat OK
    end

    Note over C1,Broker: Phase 5: OffsetCommit
    C1->>Broker: OffsetCommit<br/>(topic-P0, offset=100)
    Broker->>Broker: group.committedOffsets[P0]=100
    Broker-->>C1: Offset stored

    Note over C1,Broker: Phase 6: Offset Fetch
    C1->>Broker: OffsetFetch gen=1<br/>(topic-P0)
    Broker-->>C1: offset=100

    Note over C1,Broker: Phase 7: LeaveGroup
    C1->>Broker: LeaveGroup
    Broker->>Broker: Remove C1 from members<br/>Trigger new rebalance
    Broker-->>C1: OK

    C2->>Broker: JoinGroup v0<br/>(rejoin)
    Broker->>Broker: New rebalance cycle starts
```

## 구현 상세 (Implementation Details)

### GroupCoordinator
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/coordinator/GroupCoordinator.kt`

#### 1. JoinGroup 처리 (JoinGroup Handling)

```kotlin
fun handleJoinGroup(request: JoinGroupRequest): CompletableFuture<JoinGroupResponse> {
    val group = getOrCreateGroup(request.groupId)
    val future = CompletableFuture<JoinGroupResponse>()

    synchronized(group) {
        // 세션 타임아웃 검증
        if (request.sessionTimeoutMs < config.groupMinSessionTimeoutMs ||
            request.sessionTimeoutMs > config.groupMaxSessionTimeoutMs
        ) {
            future.complete(JoinGroupResponse(errorCode = INVALID_SESSION_TIMEOUT))
            return future
        }

        // memberId 할당 또는 검증
        val memberId = if (request.memberId.isEmpty()) {
            "${request.groupId}-${UUID.randomUUID()}"  // 새 멤버
        } else {
            request.memberId  // 기존 멤버
        }

        // 기존 멤버ID 검증
        if (request.memberId.isNotEmpty() && !group.members.containsKey(request.memberId)) {
            future.complete(JoinGroupResponse(errorCode = UNKNOWN_MEMBER_ID))
            return future
        }

        // 멤버 추가
        val member = MemberMetadata(...)
        group.addMember(member)

        // 리더 설정
        if (group.leaderId == null) {
            group.leaderId = memberId
        }

        // 대기 future 저장
        group.pendingJoinFutures[memberId] = future

        // 상태에 따른 처리
        when (group.state) {
            PREPARING_REBALANCE -> {
                // 이미 rebalance 중 → 타이머 발동 때 포함됨
            }
            COMPLETING_REBALANCE -> {
                // Sync 중 새 멤버 → 새 rebalance 시작
                group.transitionTo(PREPARING_REBALANCE)
                scheduler.schedule({
                    triggerRebalance(group)
                }, config.groupInitialRebalanceDelayMs.toLong(), TimeUnit.MILLISECONDS)
            }
            else -> {  // EMPTY, STABLE, DEAD
                // 새로운 rebalance 시작
                group.transitionTo(PREPARING_REBALANCE)
                scheduler.schedule({
                    triggerRebalance(group)
                }, config.groupInitialRebalanceDelayMs.toLong(), TimeUnit.MILLISECONDS)
            }
        }
    }
    return future
}
```

#### 2. Rebalance 트리거 (Rebalance Trigger)

```kotlin
private fun triggerRebalance(group: GroupMetadata) {
    synchronized(group) {
        if (group.state != PREPARING_REBALANCE) return

        // 다음 generation 초기화
        group.initNextGeneration()  // generationId++, protocolName 선택
        group.transitionTo(COMPLETING_REBALANCE)

        val leaderId = group.leaderId ?: return
        val protocolName = group.protocolName ?: ""
        val generationId = group.generationId

        // 모든 pending join future 완료
        val pendingFutures = group.pendingJoinFutures.toMap()
        group.pendingJoinFutures.clear()

        for ((memberId, joinFuture) in pendingFutures) {
            val isLeader = memberId == leaderId
            val memberList = if (isLeader) {
                // 리더만 전체 멤버 목록 받음
                group.allMembers().map { m ->
                    JoinGroupResponse.JoinGroupMember(
                        memberId = m.memberId,
                        groupInstanceId = m.groupInstanceId,
                        metadata = m.protocols.find { it.name == protocolName }?.metadata ?: ByteArray(0)
                    )
                }
            } else {
                emptyList()
            }

            joinFuture.complete(
                JoinGroupResponse(
                    errorCode = NONE,
                    generationId = generationId,
                    protocolType = group.protocolType,
                    protocolName = protocolName,
                    leader = leaderId,
                    memberId = memberId,
                    members = memberList
                )
            )
        }
    }
}
```

#### 3. SyncGroup 처리 (SyncGroup Handling)

```kotlin
fun handleSyncGroup(request: SyncGroupRequest): CompletableFuture<SyncGroupResponse> {
    val future = CompletableFuture<SyncGroupResponse>()
    val group = groups[request.groupId] ?: return errorFuture(UNKNOWN_MEMBER_ID)

    synchronized(group) {
        // 상태 검증
        if (group.state == DEAD) return errorFuture(UNKNOWN_MEMBER_ID)
        if (!group.members.containsKey(request.memberId)) return errorFuture(UNKNOWN_MEMBER_ID)
        if (group.state == PREPARING_REBALANCE) return errorFuture(REBALANCE_IN_PROGRESS)
        if (group.generationId != request.generationId) return errorFuture(ILLEGAL_GENERATION)

        group.pendingSyncFutures[request.memberId] = future

        // 리더가 할당 전송
        if (request.memberId == group.leaderId && request.assignments.isNotEmpty()) {
            // 멤버에 할당 저장
            for (assignment in request.assignments) {
                group.getMember(assignment.memberId)?.assignment = assignment.assignment
            }

            // 모든 pending sync future 완료
            val pendingSyncs = group.pendingSyncFutures.toMap()
            group.pendingSyncFutures.clear()
            group.transitionTo(STABLE)

            for ((memberId, syncFuture) in pendingSyncs) {
                val memberAssignment = group.getMember(memberId)?.assignment ?: ByteArray(0)
                syncFuture.complete(
                    SyncGroupResponse(
                        errorCode = NONE,
                        protocolType = group.protocolType,
                        protocolName = group.protocolName,
                        assignment = memberAssignment
                    )
                )
            }
        }
        // 비-리더는 대기
        else if (request.memberId != group.leaderId) {
            // 30초 타임아웃 후 할당 반환
            scheduler.schedule({
                synchronized(group) {
                    val syncFuture = group.pendingSyncFutures.remove(request.memberId)
                    if (syncFuture != null && !syncFuture.isDone) {
                        val memberAssignment = group.getMember(request.memberId)?.assignment ?: ByteArray(0)
                        syncFuture.complete(SyncGroupResponse(..., assignment = memberAssignment))
                    }
                }
            }, 30, TimeUnit.SECONDS)
        }
    }
    return future
}
```

#### 4. Heartbeat 처리 (Heartbeat Handling)

```kotlin
fun handleHeartbeat(request: HeartbeatRequest): HeartbeatResponse {
    val group = groups[request.groupId]
        ?: return HeartbeatResponse(errorCode = UNKNOWN_MEMBER_ID)

    synchronized(group) {
        if (!group.members.containsKey(request.memberId)) {
            return HeartbeatResponse(errorCode = UNKNOWN_MEMBER_ID)
        }

        return when (group.state) {
            STABLE -> {
                // STABLE에서는 generation이 정확히 일치해야 함
                if (group.generationId != request.generationId) {
                    return HeartbeatResponse(errorCode = ILLEGAL_GENERATION)
                }
                group.getMember(request.memberId)?.heartbeatSatisfied = true
                HeartbeatResponse(errorCode = NONE)
            }
            PREPARING_REBALANCE, COMPLETING_REBALANCE -> {
                // Rebalance 중: generation 관계없이 OK
                // 클라이언트가 re-join하라고 알림
                HeartbeatResponse(errorCode = REBALANCE_IN_PROGRESS)
            }
            DEAD, EMPTY -> {
                HeartbeatResponse(errorCode = UNKNOWN_MEMBER_ID)
            }
        }
    }
}
```

#### 5. 오프셋 커밋 (Offset Commit)

```kotlin
fun handleOffsetCommit(request: OffsetCommitRequest): OffsetCommitResponse {
    val group = getOrCreateGroup(request.groupId)

    synchronized(group) {
        val topicResponses = request.topics.map { topic ->
            val partitionResponses = topic.partitions.map { partition ->
                val tp = TopicPartition(topic.name, partition.partitionIndex)
                group.committedOffsets[tp] = OffsetAndMetadata(
                    offset = partition.committedOffset,
                    leaderEpoch = partition.committedLeaderEpoch,
                    metadata = partition.committedMetadata
                )
                OffsetCommitResponse.OffsetCommitPartitionResponse(
                    partitionIndex = partition.partitionIndex,
                    errorCode = NONE
                )
            }
            OffsetCommitResponse.OffsetCommitTopicResponse(name = topic.name, partitions = partitionResponses)
        }
        return OffsetCommitResponse(topics = topicResponses)
    }
}
```

### GroupMetadata
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/coordinator/GroupMetadata.kt`

```kotlin
class GroupMetadata(val groupId: String) {
    @Volatile var state: GroupState = GroupState.EMPTY
    val members: MutableMap<String, MemberMetadata> = mutableMapOf()
    @Volatile var generationId: Int = 0
    @Volatile var protocolType: String? = null
    @Volatile var protocolName: String? = null
    @Volatile var leaderId: String? = null

    // Delayed-response pattern: 모든 멤버가 준비될 때까지 holding
    val pendingJoinFutures: MutableMap<String, CompletableFuture<JoinGroupResponse>> = mutableMapOf()
    val pendingSyncFutures: MutableMap<String, CompletableFuture<SyncGroupResponse>> = mutableMapOf()

    // 각 파티션의 커밋된 오프셋
    val committedOffsets: MutableMap<TopicPartition, OffsetAndMetadata> = mutableMapOf()

    // ...
}
```

## Delayed-Response Pattern (지연 응답 패턴)

Mini-Kafka는 모든 멤버가 준비될 때까지 응답을 지연하는 "purgatory" 패턴을 구현합니다:

1. **요청 수신:** `handleJoinGroup()`에서 `CompletableFuture`를 생성
2. **대기:** `pendingJoinFutures` map에 저장
3. **트리거:** Rebalance 타이머 발동 시 future 완료
4. **응답 전송:** Future 완료 → Netty 응답 자동 전송

## 세션 타임아웃 (Session Timeout)

- **범위:** `groupMinSessionTimeoutMs` ~ `groupMaxSessionTimeoutMs`
- **목적:** 크래시된 멤버를 감지하는 시간 범위
- **검증:** JoinGroup 요청에서 확인 후 범위 밖이면 INVALID_SESSION_TIMEOUT 에러

## 프로토콜 선택 (Protocol Selection)

```kotlin
fun selectProtocol(): String? {
    if (members.isEmpty()) return null
    // 모든 멤버가 지원하는 프로토콜 찾기 (가장 먼저 나타나는 것)
    val candidates = members.values.first().protocols.map { it.name }.toSet()
    return candidates.firstOrNull { proto ->
        members.values.all { m -> m.protocols.any { p -> p.name == proto } }
    }
}
```

## 에러 코드 (Error Codes)

| 에러 | 의미 |
|------|------|
| `NONE` (0) | 성공 |
| `UNKNOWN_MEMBER_ID` (25) | 멤버 ID 미존재 |
| `INVALID_SESSION_TIMEOUT` (61) | 세션 타임아웃 범위 초과 |
| `REBALANCE_IN_PROGRESS` (27) | 현재 rebalance 중 |
| `ILLEGAL_GENERATION` (22) | Generation ID 미일치 |

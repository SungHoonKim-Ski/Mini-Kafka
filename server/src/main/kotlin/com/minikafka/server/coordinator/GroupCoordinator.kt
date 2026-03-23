package com.minikafka.server.coordinator

import com.minikafka.protocol.errors.ErrorCode
import com.minikafka.protocol.message.*
import com.minikafka.server.BrokerConfig
import org.slf4j.LoggerFactory
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

/**
 * Manages consumer group lifecycle and offset storage.
 *
 * ## State machine
 * ```
 * EMPTY --> PREPARING_REBALANCE --> COMPLETING_REBALANCE --> STABLE --> DEAD
 *   ^            |                        |                   |
 *   |            v                        v                   v
 *   +--- (all members leave) <------- (member leaves / times out)
 * ```
 *
 * **Delayed-response pattern (purgatory):**
 * [handleJoinGroup] and [handleSyncGroup] return [CompletableFuture]s that are held open
 * until all members have joined or the leader has sent assignments, respectively.
 * The Netty response is written only when the future completes.
 *
 * **Session timeout:** each member's heartbeat deadline is tracked by the scheduler.
 * If a member misses its deadline, it is removed and a rebalance is triggered.
 */
class GroupCoordinator(private val config: BrokerConfig) {

    private val logger = LoggerFactory.getLogger(GroupCoordinator::class.java)
    private val groups = ConcurrentHashMap<String, GroupMetadata>()
    private val scheduler: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor { r ->
        Thread(r, "group-coordinator-scheduler").also { it.isDaemon = true }
    }

    private fun getOrCreateGroup(groupId: String): GroupMetadata =
        groups.computeIfAbsent(groupId) { GroupMetadata(it) }

    fun handleJoinGroup(request: JoinGroupRequest): CompletableFuture<JoinGroupResponse> {
        val group = getOrCreateGroup(request.groupId)
        val future = CompletableFuture<JoinGroupResponse>()

        synchronized(group) {
            // Validate session timeout
            if (request.sessionTimeoutMs < config.groupMinSessionTimeoutMs ||
                request.sessionTimeoutMs > config.groupMaxSessionTimeoutMs
            ) {
                future.complete(
                    JoinGroupResponse(
                        errorCode = ErrorCode.INVALID_SESSION_TIMEOUT.code,
                        generationId = -1,
                        protocolName = "",
                        leader = "",
                        memberId = request.memberId
                    )
                )
                return future
            }

            // Assign memberId if empty
            val memberId = if (request.memberId.isEmpty()) {
                "${request.groupId}-${UUID.randomUUID()}"
            } else {
                request.memberId
            }

            // If member with this id doesn't exist and memberId was provided, it's unknown
            if (request.memberId.isNotEmpty() && !group.members.containsKey(request.memberId)) {
                future.complete(
                    JoinGroupResponse(
                        errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code,
                        generationId = -1,
                        protocolName = "",
                        leader = "",
                        memberId = request.memberId
                    )
                )
                return future
            }

            val member = MemberMetadata(
                memberId = memberId,
                groupInstanceId = request.groupInstanceId,
                clientId = request.groupId,
                clientHost = "",
                protocolType = request.protocolType,
                protocols = request.protocols.map { MemberProtocol(it.name, it.metadata) },
                sessionTimeoutMs = request.sessionTimeoutMs,
                rebalanceTimeoutMs = if (request.rebalanceTimeoutMs > 0) request.rebalanceTimeoutMs else request.sessionTimeoutMs
            )
            group.addMember(member)

            // Set leader to first member
            if (group.leaderId == null) {
                group.leaderId = memberId
            }

            group.protocolType = request.protocolType
            group.pendingJoinFutures[memberId] = future

            when (group.state) {
                GroupState.PREPARING_REBALANCE -> {
                    // Already rebalancing — member will be included when the trigger fires.
                }
                GroupState.COMPLETING_REBALANCE -> {
                    // Drain any stale pending sync futures — the sync phase is being aborted.
                    val staleSyncs = group.pendingSyncFutures.toMap()
                    group.pendingSyncFutures.clear()
                    group.transitionTo(GroupState.PREPARING_REBALANCE)
                    for ((_, syncFuture) in staleSyncs) {
                        syncFuture.complete(SyncGroupResponse(errorCode = ErrorCode.REBALANCE_IN_PROGRESS.code, assignment = ByteArray(0)))
                    }
                    val rebalanceDelayMs = config.groupInitialRebalanceDelayMs.toLong()
                    scheduler.schedule({
                        triggerRebalance(group)
                    }, rebalanceDelayMs, TimeUnit.MILLISECONDS)
                }
                else -> {
                    // EMPTY, STABLE, DEAD → start a new rebalance
                    group.transitionTo(GroupState.PREPARING_REBALANCE)
                    val rebalanceDelayMs = config.groupInitialRebalanceDelayMs.toLong()
                    scheduler.schedule({
                        triggerRebalance(group)
                    }, rebalanceDelayMs, TimeUnit.MILLISECONDS)
                }
            }
        }

        return future
    }

    private fun triggerRebalance(group: GroupMetadata) {
        synchronized(group) {
            if (group.state != GroupState.PREPARING_REBALANCE) return

            group.initNextGeneration()
            group.transitionTo(GroupState.COMPLETING_REBALANCE)

            val leaderId = group.leaderId ?: return
            val protocolName = group.protocolName ?: ""
            val generationId = group.generationId

            // Complete all pending join futures
            val pendingFutures = group.pendingJoinFutures.toMap()
            group.pendingJoinFutures.clear()

            for ((memberId, joinFuture) in pendingFutures) {
                val isLeader = memberId == leaderId
                val memberList = if (isLeader) {
                    group.allMembers().map { m ->
                        val metadata = m.protocols.find { it.name == protocolName }?.metadata ?: ByteArray(0)
                        JoinGroupResponse.JoinGroupMember(
                            memberId = m.memberId,
                            groupInstanceId = m.groupInstanceId,
                            metadata = metadata
                        )
                    }
                } else {
                    emptyList()
                }

                joinFuture.complete(
                    JoinGroupResponse(
                        errorCode = ErrorCode.NONE.code,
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

    fun handleSyncGroup(request: SyncGroupRequest): CompletableFuture<SyncGroupResponse> {
        val future = CompletableFuture<SyncGroupResponse>()
        val group = groups[request.groupId]

        if (group == null) {
            future.complete(
                SyncGroupResponse(
                    errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code,
                    assignment = ByteArray(0)
                )
            )
            return future
        }

        synchronized(group) {
            if (group.state == GroupState.DEAD) {
                future.complete(SyncGroupResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code, assignment = ByteArray(0)))
                return future
            }

            if (!group.members.containsKey(request.memberId)) {
                future.complete(SyncGroupResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code, assignment = ByteArray(0)))
                return future
            }

            // If a new member joined and kicked off a new rebalance while we were syncing,
            // tell this member to re-join.
            if (group.state == GroupState.PREPARING_REBALANCE) {
                future.complete(SyncGroupResponse(errorCode = ErrorCode.REBALANCE_IN_PROGRESS.code, assignment = ByteArray(0)))
                return future
            }

            if (group.generationId != request.generationId) {
                future.complete(SyncGroupResponse(errorCode = ErrorCode.ILLEGAL_GENERATION.code, assignment = ByteArray(0)))
                return future
            }

            group.pendingSyncFutures[request.memberId] = future

            // Leader sends assignments
            if (request.memberId == group.leaderId && request.assignments.isNotEmpty()) {
                // Store assignments on members
                for (assignment in request.assignments) {
                    group.getMember(assignment.memberId)?.assignment = assignment.assignment
                }

                // Complete all pending sync futures
                val pendingSyncs = group.pendingSyncFutures.toMap()
                group.pendingSyncFutures.clear()
                group.transitionTo(GroupState.STABLE)

                for ((memberId, syncFuture) in pendingSyncs) {
                    val memberAssignment = group.getMember(memberId)?.assignment ?: ByteArray(0)
                    syncFuture.complete(
                        SyncGroupResponse(
                            errorCode = ErrorCode.NONE.code,
                            protocolType = group.protocolType,
                            protocolName = group.protocolName,
                            assignment = memberAssignment
                        )
                    )
                }
            }
            // Non-leaders wait; schedule a timeout to complete them if leader doesn't respond
            else if (request.memberId != group.leaderId) {
                scheduler.schedule({
                    synchronized(group) {
                        val syncFuture = group.pendingSyncFutures.remove(request.memberId)
                        if (syncFuture != null && !syncFuture.isDone) {
                            val memberAssignment = group.getMember(request.memberId)?.assignment ?: ByteArray(0)
                            syncFuture.complete(
                                SyncGroupResponse(
                                    errorCode = ErrorCode.NONE.code,
                                    protocolType = group.protocolType,
                                    protocolName = group.protocolName,
                                    assignment = memberAssignment
                                )
                            )
                        }
                    }
                }, 30, TimeUnit.SECONDS)
            }
        }

        return future
    }

    fun handleHeartbeat(request: HeartbeatRequest): HeartbeatResponse {
        val group = groups[request.groupId]
            ?: return HeartbeatResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code)

        synchronized(group) {
            if (!group.members.containsKey(request.memberId)) {
                return HeartbeatResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code)
            }

            return when (group.state) {
                GroupState.STABLE -> {
                    // In STABLE, generation must match exactly.
                    if (group.generationId != request.generationId) {
                        return HeartbeatResponse(errorCode = ErrorCode.ILLEGAL_GENERATION.code)
                    }
                    group.getMember(request.memberId)?.heartbeatSatisfied = true
                    HeartbeatResponse(errorCode = ErrorCode.NONE.code)
                }
                GroupState.PREPARING_REBALANCE, GroupState.COMPLETING_REBALANCE -> {
                    // During a rebalance, valid members get REBALANCE_IN_PROGRESS regardless
                    // of their generation. This tells them to re-join without treating it as
                    // a fatal error that causes ILLEGAL_GENERATION loops.
                    HeartbeatResponse(errorCode = ErrorCode.REBALANCE_IN_PROGRESS.code)
                }
                GroupState.DEAD -> HeartbeatResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code)
                GroupState.EMPTY -> HeartbeatResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code)
            }
        }
    }

    fun handleLeaveGroup(request: LeaveGroupRequest): LeaveGroupResponse {
        val group = groups[request.groupId]
            ?: return LeaveGroupResponse(errorCode = ErrorCode.UNKNOWN_MEMBER_ID.code)

        synchronized(group) {
            val memberIds = if (request.members.isNotEmpty()) {
                request.members.map { it.memberId }
            } else {
                listOf(request.memberId)
            }

            val memberResponses = memberIds.map { memberId ->
                val removed = group.removeMember(memberId)
                LeaveGroupResponse.LeaveMemberResponse(
                    memberId = memberId,
                    errorCode = if (removed != null) ErrorCode.NONE.code else ErrorCode.UNKNOWN_MEMBER_ID.code
                )
            }

            // Trigger rebalance if group was stable and has remaining members
            if (group.state == GroupState.STABLE && group.memberCount() > 0) {
                group.transitionTo(GroupState.PREPARING_REBALANCE)
                scheduler.schedule({
                    triggerRebalance(group)
                }, config.groupInitialRebalanceDelayMs.toLong(), TimeUnit.MILLISECONDS)
            } else if (group.memberCount() == 0) {
                group.transitionTo(GroupState.EMPTY)
                group.leaderId = null
            }

            return LeaveGroupResponse(
                errorCode = ErrorCode.NONE.code,
                members = memberResponses
            )
        }
    }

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
                        errorCode = ErrorCode.NONE.code
                    )
                }
                OffsetCommitResponse.OffsetCommitTopicResponse(name = topic.name, partitions = partitionResponses)
            }
            return OffsetCommitResponse(topics = topicResponses)
        }
    }

    fun handleOffsetFetch(request: OffsetFetchRequest): OffsetFetchResponse {
        // v8+: Groups[] format
        if (request.groups.isNotEmpty()) {
            val groupResponses = request.groups.map { reqGroup ->
                val group = groups[reqGroup.groupId]
                val topicResponses = fetchTopicsForGroup(group, reqGroup.topics)
                OffsetFetchResponse.OffsetFetchGroupResponse(
                    groupId = reqGroup.groupId,
                    topics = topicResponses,
                    errorCode = ErrorCode.NONE.code
                )
            }
            return OffsetFetchResponse(groups = groupResponses)
        }

        // v0-7: flat groupId+topics format
        val group = groups[request.groupId]
        val topicResponses = fetchTopicsForGroup(group, request.topics)
        return OffsetFetchResponse(topics = topicResponses)
    }

    private fun fetchTopicsForGroup(
        group: GroupMetadata?,
        requestTopics: List<OffsetFetchRequest.OffsetFetchTopic>?
    ): List<OffsetFetchResponse.OffsetFetchTopicResponse> {
        return if (requestTopics == null) {
            if (group == null) emptyList()
            else synchronized(group) {
                group.committedOffsets.entries
                    .groupBy { it.key.topic }
                    .map { (topicName, entries) ->
                        OffsetFetchResponse.OffsetFetchTopicResponse(
                            name = topicName,
                            partitions = entries.map { (tp, oam) ->
                                OffsetFetchResponse.OffsetFetchPartitionResponse(
                                    partitionIndex = tp.partition,
                                    committedOffset = oam.offset,
                                    committedLeaderEpoch = oam.leaderEpoch,
                                    metadata = oam.metadata,
                                    errorCode = ErrorCode.NONE.code
                                )
                            }
                        )
                    }
            }
        } else {
            requestTopics.map { topic ->
                val partitions = topic.partitionIndexes.map { partIndex ->
                    val tp = TopicPartition(topic.name, partIndex)
                    val oam = group?.let { synchronized(it) { it.committedOffsets[tp] } }
                    OffsetFetchResponse.OffsetFetchPartitionResponse(
                        partitionIndex = partIndex,
                        committedOffset = oam?.offset ?: -1L,
                        committedLeaderEpoch = oam?.leaderEpoch ?: -1,
                        metadata = oam?.metadata,
                        errorCode = ErrorCode.NONE.code
                    )
                }
                OffsetFetchResponse.OffsetFetchTopicResponse(name = topic.name, partitions = partitions)
            }
        }
    }

    fun shutdown() {
        scheduler.shutdown()
    }
}

package com.minikafka.server.coordinator

import com.minikafka.protocol.message.JoinGroupResponse
import com.minikafka.protocol.message.SyncGroupResponse
import java.util.concurrent.CompletableFuture

data class TopicPartition(val topic: String, val partition: Int)

data class OffsetAndMetadata(
    val offset: Long,
    val leaderEpoch: Int = -1,
    val metadata: String? = null
)

/**
 * Holds all mutable state for a single consumer group.
 *
 * Includes group generation tracking, member metadata, pending join/sync futures
 * (for the delayed-response pattern), and committed offset storage.
 * All mutation must happen under `synchronized(this)` to guarantee consistency.
 */
class GroupMetadata(val groupId: String) {

    @Volatile var state: GroupState = GroupState.EMPTY
    val members: MutableMap<String, MemberMetadata> = mutableMapOf()
    @Volatile var generationId: Int = 0
    @Volatile var protocolType: String? = null
    @Volatile var protocolName: String? = null
    @Volatile var leaderId: String? = null

    val pendingJoinFutures: MutableMap<String, CompletableFuture<JoinGroupResponse>> = mutableMapOf()
    val pendingSyncFutures: MutableMap<String, CompletableFuture<SyncGroupResponse>> = mutableMapOf()
    val committedOffsets: MutableMap<TopicPartition, OffsetAndMetadata> = mutableMapOf()

    @Synchronized
    fun addMember(member: MemberMetadata) {
        members[member.memberId] = member
    }

    @Synchronized
    fun removeMember(memberId: String): MemberMetadata? {
        return members.remove(memberId)
    }

    @Synchronized
    fun getMember(memberId: String): MemberMetadata? = members[memberId]

    @Synchronized
    fun allMembers(): List<MemberMetadata> = members.values.toList()

    @Synchronized
    fun memberCount(): Int = members.size

    @Synchronized
    fun selectProtocol(): String? {
        if (members.isEmpty()) return null
        // Pick the protocol supported by all members (most voted)
        val candidates = members.values.first().protocols.map { it.name }.toSet()
        return candidates.firstOrNull { proto ->
            members.values.all { m -> m.protocols.any { p -> p.name == proto } }
        }
    }

    @Synchronized
    fun transitionTo(newState: GroupState) {
        state = newState
    }

    @Synchronized
    fun initNextGeneration() {
        generationId++
        protocolName = selectProtocol()
        if (members.isEmpty()) {
            state = GroupState.EMPTY
        }
    }
}

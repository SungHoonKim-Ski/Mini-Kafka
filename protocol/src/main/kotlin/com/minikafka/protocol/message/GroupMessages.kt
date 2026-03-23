package com.minikafka.protocol.message

import com.minikafka.protocol.ApiKey
import com.minikafka.protocol.types.KafkaReadable
import com.minikafka.protocol.types.KafkaWritable

// ── JoinGroup ──

/**
 * JoinGroup request (API key 11) -- initiates consumer group rebalance.
 *
 * This is a **delayed-response** API: the broker holds the request until all members
 * have joined (the "purgatory" pattern), then completes all pending futures at once.
 * The leader receives the full member list to compute partition assignments.
 *
 * - v1+: rebalanceTimeoutMs (separate from sessionTimeoutMs).
 * - v5+ (KIP-345): [groupInstanceId] for static membership -- members with a stable
 *   instance ID survive transient disconnects without triggering a rebalance.
 * - v7+ (KIP-394): protocolType returned in response.
 */
data class JoinGroupRequest(
    val groupId: String,
    val sessionTimeoutMs: Int,
    val rebalanceTimeoutMs: Int = -1,
    val memberId: String,
    val groupInstanceId: String? = null,
    val protocolType: String,
    val protocols: List<JoinGroupProtocol>
) {
    data class JoinGroupProtocol(val name: String, val metadata: ByteArray)

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): JoinGroupRequest {
            val flexible = ApiKey.JOIN_GROUP.isFlexible(version)
            val groupId = readable.readString(flexible)!!
            val sessionTimeoutMs = readable.readInt32()
            val rebalanceTimeoutMs = if (version >= 1) readable.readInt32() else -1
            val memberId = readable.readString(flexible)!!
            // v5+ (KIP-345): static membership -- instance ID survives transient disconnects
            val groupInstanceId = if (version >= 5) readable.readNullableString(flexible) else null
            val protocolType = readable.readString(flexible)!!

            val protocolCount = readable.readArrayLength(flexible)
            val protocols = (0 until protocolCount).map {
                val name = readable.readString(flexible)!!
                val metadata = readable.readBytes(flexible)!!
                if (flexible) readable.skipTaggedFields()
                JoinGroupProtocol(name, metadata)
            }

            if (flexible) readable.skipTaggedFields()
            return JoinGroupRequest(groupId, sessionTimeoutMs, rebalanceTimeoutMs, memberId, groupInstanceId, protocolType, protocols)
        }
    }
}

data class JoinGroupResponse(
    val throttleTimeMs: Int = 0,
    val errorCode: Short,
    val generationId: Int,
    val protocolType: String? = null,
    val protocolName: String? = null,
    val leader: String,
    val memberId: String,
    val members: List<JoinGroupMember> = emptyList()
) {
    data class JoinGroupMember(
        val memberId: String,
        val groupInstanceId: String? = null,
        val metadata: ByteArray
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.JOIN_GROUP.isFlexible(version)
        if (version >= 2) writable.writeInt32(throttleTimeMs)
        writable.writeInt16(errorCode)
        writable.writeInt32(generationId)
        if (version >= 7) writable.writeNullableString(protocolType, flexible)
        writable.writeString(protocolName, flexible)
        writable.writeString(leader, flexible)
        writable.writeString(memberId, flexible)

        writable.writeArrayLength(members.size, flexible)
        for (member in members) {
            writable.writeString(member.memberId, flexible)
            if (version >= 5) writable.writeNullableString(member.groupInstanceId, flexible)
            writable.writeBytes(member.metadata, flexible)
            if (flexible) writable.writeEmptyTaggedFields()
        }

        if (flexible) writable.writeEmptyTaggedFields()
    }
}

// ── SyncGroup ──

/**
 * SyncGroup request (API key 14) -- distributes partition assignments after rebalance.
 *
 * Another **delayed-response** API: non-leader members block until the leader sends
 * assignments. The leader's request includes the computed assignment for every member;
 * follower requests carry an empty assignments list.
 *
 * - v3+ (KIP-345): [groupInstanceId] for static membership.
 * - v5+ (KIP-394): protocolType/protocolName echoed back.
 */
data class SyncGroupRequest(
    val groupId: String,
    val generationId: Int,
    val memberId: String,
    val groupInstanceId: String? = null,
    val protocolType: String? = null,
    val protocolName: String? = null,
    val assignments: List<SyncGroupAssignment>
) {
    data class SyncGroupAssignment(val memberId: String, val assignment: ByteArray)

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): SyncGroupRequest {
            val flexible = ApiKey.SYNC_GROUP.isFlexible(version)
            val groupId = readable.readString(flexible)!!
            val generationId = readable.readInt32()
            val memberId = readable.readString(flexible)!!
            val groupInstanceId = if (version >= 3) readable.readNullableString(flexible) else null
            val protocolType = if (version >= 5) readable.readNullableString(flexible) else null
            val protocolName = if (version >= 5) readable.readNullableString(flexible) else null

            val assignCount = readable.readArrayLength(flexible)
            val assignments = (0 until assignCount).map {
                val mid = readable.readString(flexible)!!
                val data = readable.readBytes(flexible)!!
                if (flexible) readable.skipTaggedFields()
                SyncGroupAssignment(mid, data)
            }

            if (flexible) readable.skipTaggedFields()
            return SyncGroupRequest(groupId, generationId, memberId, groupInstanceId, protocolType, protocolName, assignments)
        }
    }
}

data class SyncGroupResponse(
    val throttleTimeMs: Int = 0,
    val errorCode: Short,
    val protocolType: String? = null,
    val protocolName: String? = null,
    val assignment: ByteArray
) {
    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.SYNC_GROUP.isFlexible(version)
        if (version >= 1) writable.writeInt32(throttleTimeMs)
        writable.writeInt16(errorCode)
        if (version >= 5) {
            writable.writeNullableString(protocolType, flexible)
            writable.writeNullableString(protocolName, flexible)
        }
        writable.writeBytes(assignment, flexible)
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

// ── Heartbeat ──

/**
 * Heartbeat request (API key 12) -- keeps a consumer group member session alive.
 *
 * Sent periodically by each member. If no heartbeat arrives within the session timeout,
 * the coordinator removes the member and triggers a rebalance.
 *
 * - v3+ (KIP-345): [groupInstanceId] for static membership.
 */
data class HeartbeatRequest(
    val groupId: String,
    val generationId: Int,
    val memberId: String,
    val groupInstanceId: String? = null
) {
    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): HeartbeatRequest {
            val flexible = ApiKey.HEARTBEAT.isFlexible(version)
            val groupId = readable.readString(flexible)!!
            val generationId = readable.readInt32()
            val memberId = readable.readString(flexible)!!
            val groupInstanceId = if (version >= 3) readable.readNullableString(flexible) else null
            if (flexible) readable.skipTaggedFields()
            return HeartbeatRequest(groupId, generationId, memberId, groupInstanceId)
        }
    }
}

data class HeartbeatResponse(
    val throttleTimeMs: Int = 0,
    val errorCode: Short
) {
    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.HEARTBEAT.isFlexible(version)
        if (version >= 1) writable.writeInt32(throttleTimeMs)
        writable.writeInt16(errorCode)
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

// ── LeaveGroup ──

/**
 * LeaveGroup request (API key 13) -- graceful departure from a consumer group.
 *
 * - v0-2: single member leaves (flat memberId field).
 * - v3+ (KIP-345): batch leave with [members] array, supporting static membership.
 */
data class LeaveGroupRequest(
    val groupId: String,
    val memberId: String = "",
    val members: List<LeaveMember> = emptyList()
) {
    data class LeaveMember(val memberId: String, val groupInstanceId: String? = null)

    companion object {
        fun readFrom(readable: KafkaReadable, version: Short): LeaveGroupRequest {
            val flexible = ApiKey.LEAVE_GROUP.isFlexible(version)
            val groupId = readable.readString(flexible)!!

            return if (version >= 3) {
                // v3+ (KIP-345): batch leave -- multiple members in a single request
                val memberCount = readable.readArrayLength(flexible)
                val members = (0 until memberCount).map {
                    val memberId = readable.readString(flexible)!!
                    val instanceId = readable.readNullableString(flexible)
                    if (flexible) readable.skipTaggedFields()
                    LeaveMember(memberId, instanceId)
                }
                if (flexible) readable.skipTaggedFields()
                LeaveGroupRequest(groupId, members = members)
            } else {
                val memberId = readable.readString(flexible)!!
                if (flexible) readable.skipTaggedFields()
                LeaveGroupRequest(groupId, memberId)
            }
        }
    }
}

data class LeaveGroupResponse(
    val throttleTimeMs: Int = 0,
    val errorCode: Short,
    val members: List<LeaveMemberResponse> = emptyList()
) {
    data class LeaveMemberResponse(
        val memberId: String,
        val groupInstanceId: String? = null,
        val errorCode: Short
    )

    fun writeTo(writable: KafkaWritable, version: Short) {
        val flexible = ApiKey.LEAVE_GROUP.isFlexible(version)
        if (version >= 1) writable.writeInt32(throttleTimeMs)
        writable.writeInt16(errorCode)
        if (version >= 3) {
            writable.writeArrayLength(members.size, flexible)
            for (m in members) {
                writable.writeString(m.memberId, flexible)
                writable.writeNullableString(m.groupInstanceId, flexible)
                writable.writeInt16(m.errorCode)
                if (flexible) writable.writeEmptyTaggedFields()
            }
        }
        if (flexible) writable.writeEmptyTaggedFields()
    }
}

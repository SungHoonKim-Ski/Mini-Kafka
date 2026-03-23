package com.minikafka.server.coordinator

data class MemberProtocol(val name: String, val metadata: ByteArray)

data class MemberMetadata(
    val memberId: String,
    val groupInstanceId: String?,
    val clientId: String,
    val clientHost: String,
    val protocolType: String,
    val protocols: List<MemberProtocol>,
    var assignment: ByteArray = ByteArray(0),
    val sessionTimeoutMs: Int,
    val rebalanceTimeoutMs: Int,
    var heartbeatSatisfied: Boolean = false
)

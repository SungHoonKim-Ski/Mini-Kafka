package com.minikafka.protocol

enum class ApiKey(
    val id: Short,
    val minVersion: Short,
    val maxVersion: Short,
    val flexibleSince: Short  // -1 means no flexible versions
) {
    PRODUCE(0, 3, 9, 9),
    FETCH(1, 4, 12, 12),
    LIST_OFFSETS(2, 1, 7, 6),
    METADATA(3, 1, 12, 9),
    OFFSET_COMMIT(8, 2, 8, 8),
    OFFSET_FETCH(9, 1, 8, 6),
    FIND_COORDINATOR(10, 0, 4, 3),
    JOIN_GROUP(11, 0, 7, 6),
    HEARTBEAT(12, 0, 4, 4),
    LEAVE_GROUP(13, 0, 4, 4),
    SYNC_GROUP(14, 0, 5, 4),
    DESCRIBE_GROUPS(15, 0, 5, 5),
    LIST_GROUPS(16, 0, 4, 3),
    API_VERSIONS(18, 0, 3, 3),
    CREATE_TOPICS(19, 2, 7, 5),
    DELETE_TOPICS(20, 1, 6, 4);

    fun isFlexible(version: Short): Boolean =
        flexibleSince >= 0 && version >= flexibleSince

    fun isVersionSupported(version: Short): Boolean =
        version in minVersion..maxVersion

    /**
     * Request header version:
     *  - v2 for all flexible APIs (version >= flexibleSince): has tagged_fields
     *    Special case ApiVersions: also v2, but clientId uses legacy string (flexibleVersions="none" for ClientId)
     *  - v1 for non-flexible versions that have clientId
     *  - v0 for very old versions without clientId (only ControlledShutdown v0)
     */
    fun requestHeaderVersion(apiVersion: Short): Short = when {
        isFlexible(apiVersion) -> 2
        else -> 1
    }

    /**
     * Response header version: v1 for flexible, v0 for legacy.
     * Special case: API_VERSIONS always uses response header v0 (no tagged_fields in header)
     * to maintain backward compatibility — older clients must be able to parse the header.
     * Per ApiVersionsResponse.json: "Tagged fields are only supported in the body but not in the header."
     */
    fun responseHeaderVersion(apiVersion: Short): Short = when {
        this == API_VERSIONS -> 0
        isFlexible(apiVersion) -> 1
        else -> 0
    }

    companion object {
        private val byId = entries.associateBy { it.id }
        fun fromId(id: Short): ApiKey? = byId[id]
    }
}

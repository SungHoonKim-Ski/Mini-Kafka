package com.minikafka.server.coordinator

enum class GroupState {
    EMPTY, PREPARING_REBALANCE, COMPLETING_REBALANCE, STABLE, DEAD
}

package com.yasashny.shardkv.router.strategy

import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.RingPosition
import com.yasashny.shardkv.common.StrategyType

interface ShardingStrategy {
    val type: StrategyType
    fun rebuild(nodes: List<NodeInfo>)
    fun route(key: String): String?
    fun ringPositions(): List<RingPosition> = emptyList()
}

abstract class OrderedNodeStrategy : ShardingStrategy {
    @Volatile
    protected var orderedNodes: List<NodeInfo> = emptyList()

    override fun rebuild(nodes: List<NodeInfo>) {
        orderedNodes = nodes.sortedBy { it.nodeId }
    }
}

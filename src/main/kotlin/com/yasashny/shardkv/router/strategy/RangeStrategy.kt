package com.yasashny.shardkv.router.strategy

import com.yasashny.shardkv.common.StrategyType

class RangeStrategy : OrderedNodeStrategy() {
    override val type: StrategyType = StrategyType.RANGE

    @Volatile
    private var boundaries: List<String> = emptyList()

    fun setBoundaries(newBoundaries: List<String>) {
        val expected = orderedNodes.size - 1
        require(orderedNodes.isNotEmpty()) { "no nodes registered" }
        require(newBoundaries.size == expected) {
            "expected $expected boundaries for ${orderedNodes.size} nodes, got ${newBoundaries.size}"
        }
        require(newBoundaries == newBoundaries.sorted()) {
            "boundaries must be in lexicographic order"
        }
        boundaries = newBoundaries
    }

    fun boundaries(): List<String> = boundaries

    override fun route(key: String): String? {
        val nodes = orderedNodes
        if (nodes.isEmpty()) return null
        if (boundaries.size != nodes.size - 1) return null
        for ((idx, b) in boundaries.withIndex()) {
            if (key < b) return nodes[idx].nodeId
        }
        return nodes.last().nodeId
    }
}

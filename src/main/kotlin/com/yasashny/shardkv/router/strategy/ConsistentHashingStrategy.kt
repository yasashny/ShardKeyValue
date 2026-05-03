package com.yasashny.shardkv.router.strategy

import com.yasashny.shardkv.common.HashUtil
import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.RingPosition
import com.yasashny.shardkv.common.StrategyType
import java.util.TreeMap

class ConsistentHashingStrategy(
    initialVnodes: Int = 3
) : ShardingStrategy {
    override val type: StrategyType = StrategyType.CONSISTENT_HASHING

    @Volatile
    private var ring: TreeMap<Long, String> = TreeMap()

    @Volatile
    private var nodeToTokens: Map<String, List<Long>> = emptyMap()

    @Volatile
    private var vnodes: Int = initialVnodes

    init {
        require(initialVnodes >= 1) { "vnodes must be >= 1" }
    }

    fun setVnodes(count: Int) {
        require(count >= 1) { "vnodes must be >= 1" }
        vnodes = count
    }

    fun vnodes(): Int = vnodes

    override fun rebuild(nodes: List<NodeInfo>) {
        val newRing = TreeMap<Long, String>()
        val reverse = HashMap<String, MutableList<Long>>()
        for (node in nodes) {
            val effectiveVnodes = vnodes * node.weight.coerceAtLeast(1)
            for (i in 0 until effectiveVnodes) {
                val token = HashUtil.sha256Long("${node.nodeId}#$i")

                var probe = token
                while (newRing.containsKey(probe)) probe++
                newRing[probe] = node.nodeId
                reverse.getOrPut(node.nodeId) { mutableListOf() }.add(probe)
            }
        }
        ring = newRing
        nodeToTokens = reverse
    }

    override fun route(key: String): String? {
        val r = ring
        if (r.isEmpty()) return null
        val h = HashUtil.sha256Long(key)
        val ceiling = r.ceilingEntry(h)
        return (ceiling ?: r.firstEntry()).value
    }

    override fun ringPositions(): List<RingPosition> {
        val tokensByNode = nodeToTokens
        val result = ArrayList<RingPosition>()
        for ((nodeId, tokens) in tokensByNode) {
            val sorted = tokens.sorted()
            for ((i, t) in sorted.withIndex()) {
                result.add(RingPosition(token = t, nodeId = nodeId, vnodeIndex = i))
            }
        }
        return result.sortedBy { it.token }
    }

}

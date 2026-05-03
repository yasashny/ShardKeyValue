package com.yasashny.shardkv.router

import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.StrategyType
import com.yasashny.shardkv.router.strategy.ConsistentHashingStrategy
import com.yasashny.shardkv.router.strategy.HashModNStrategy
import com.yasashny.shardkv.router.strategy.RangeStrategy
import com.yasashny.shardkv.router.strategy.ShardingStrategy
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

class ClusterState(initialVnodes: Int = Defaults.VNODES) {
    private val lock = ReentrantReadWriteLock()
    private val nodesById = LinkedHashMap<String, NodeInfo>()
    private val availability = ConcurrentHashMap<String, Boolean>()

    private val rangeStrategy = RangeStrategy()
    private val hashModNStrategy = HashModNStrategy()
    private val consistentStrategy = ConsistentHashingStrategy(initialVnodes = initialVnodes)
    private var activeStrategy: ShardingStrategy = hashModNStrategy

    init {
        rebuildAll()
    }

    sealed class RouteResult {
        data class Found(val node: NodeInfo) : RouteResult()
        data object NoTarget : RouteResult()
        data class Unavailable(val nodeId: String) : RouteResult()
    }

    fun snapshot(): ClusterSnapshot = lock.read {
        ClusterSnapshot(
            nodes = nodesById.values.toList(),
            strategyType = activeStrategy.type,
            availability = HashMap(availability),
            vnodes = consistentStrategy.vnodes(),
            boundaries = rangeStrategy.boundaries()
        )
    }

    fun nodes(): List<NodeInfo> = lock.read { nodesById.values.toList() }

    fun availableNodes(): List<NodeInfo> = lock.read {
        nodesById.values.filter { availability[it.nodeId] == true }
    }

    fun isAvailable(nodeId: String): Boolean = availability[nodeId] == true

    fun nodeById(nodeId: String): NodeInfo? = lock.read { nodesById[nodeId] }

    fun routeToNode(key: String): RouteResult = lock.read {
        val targetId = activeStrategy.route(key) ?: return@read RouteResult.NoTarget
        if (availability[targetId] != true) return@read RouteResult.Unavailable(targetId)
        val node = nodesById[targetId] ?: return@read RouteResult.NoTarget
        RouteResult.Found(node)
    }

    fun activeType(): StrategyType = lock.read { activeStrategy.type }

    fun ringPositions() = lock.read { activeStrategy.ringPositions() }

    fun routeKeyToNodeId(key: String): String? = lock.read { activeStrategy.route(key) }

    fun shardsForRange(fromInclusive: String, toExclusive: String): List<NodeInfo> = lock.read {
        if (activeStrategy.type != StrategyType.RANGE) return@read nodesById.values.toList()
        val nodes = nodesById.values.sortedBy { it.nodeId }
        val boundaries = rangeStrategy.boundaries()
        if (boundaries.size != nodes.size - 1) return@read emptyList()
        val out = ArrayList<NodeInfo>()
        for ((idx, node) in nodes.withIndex()) {
            val low = if (idx == 0) null else boundaries[idx - 1]
            val high = if (idx == boundaries.size) null else boundaries[idx]
            val intersects = (high == null || high > fromInclusive) && (low == null || low < toExclusive)
            if (intersects) out.add(node)
        }
        out
    }

    fun addNode(node: NodeInfo) {
        lock.write {
            require(!nodesById.containsKey(node.nodeId)) { "node ${node.nodeId} already exists" }
            nodesById[node.nodeId] = node
            availability[node.nodeId] = true
            rebuildAll()
        }
    }

    fun removeNode(nodeId: String): NodeInfo? = lock.write {
        val removed = nodesById.remove(nodeId)
        availability.remove(nodeId)
        if (removed != null) rebuildAll()
        removed
    }

    fun setNodeWeight(nodeId: String, weight: Int): Boolean {
        require(weight >= 1) { "weight must be >= 1" }
        return lock.write {
            val existing = nodesById[nodeId] ?: return@write false
            nodesById[nodeId] = existing.copy(weight = weight)
            rebuildAll()
            true
        }
    }

    fun setStrategy(type: StrategyType) = lock.write {
        activeStrategy = when (type) {
            StrategyType.RANGE -> rangeStrategy
            StrategyType.HASH_MOD_N -> hashModNStrategy
            StrategyType.CONSISTENT_HASHING -> consistentStrategy
        }
        rebuildAll()
    }

    fun setVnodes(count: Int) {
        require(count >= 1) { "vnodes must be >= 1" }
        lock.write {
            consistentStrategy.setVnodes(count)
            rebuildAll()
        }
    }

    fun setBoundaries(newBoundaries: List<String>) = lock.write {
        rangeStrategy.setBoundaries(newBoundaries)
    }

    fun markAvailable(nodeId: String, available: Boolean) {
        if (nodesById.containsKey(nodeId)) {
            availability[nodeId] = available
        }
    }

    private fun rebuildAll() {
        val nodes = nodesById.values.toList()
        hashModNStrategy.rebuild(nodes)
        consistentStrategy.rebuild(nodes)
        rangeStrategy.rebuild(nodes)
    }
}

data class ClusterSnapshot(
    val nodes: List<NodeInfo>,
    val strategyType: StrategyType,
    val availability: Map<String, Boolean>,
    val vnodes: Int,
    val boundaries: List<String>
)

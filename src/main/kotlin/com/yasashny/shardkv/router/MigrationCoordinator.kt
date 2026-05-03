package com.yasashny.shardkv.router

import com.yasashny.shardkv.common.MigrationReport
import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.STATUS_OK
import com.yasashny.shardkv.common.fmt
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

class MigrationCoordinator(
    private val state: ClusterState,
    private val client: ShardClient,
    private val parallelism: Int = Defaults.MIGRATION_PARALLELISM
) {
    private val logger = LoggerFactory.getLogger(MigrationCoordinator::class.java)

    suspend fun rebalance(): MigrationReport {
        val nodes = state.availableNodes()
        if (nodes.isEmpty()) return emptyReport()

        val perNodeKeys = fetchPerNodeKeys(nodes)
        val total = perNodeKeys.values.sumOf { it.size }.toLong()
        val nodesById = state.nodes().associateBy { it.nodeId }

        return migrateAllAndReport(total, label = "Rebalance") { tracker ->
            perNodeKeys.map { (sourceNode, keys) ->
                async { migrateKeys(keys, sourceNode, nodesById, tracker, captureValue = ::pullValueFromSource) }
            }.awaitAll()
        }
    }

    suspend fun migrateForAdd(newNodeId: String): MigrationReport {
        logger.info("Migration after add of '{}'", newNodeId)
        return rebalance()
    }

    suspend fun migrateForRemoval(nodeId: String): MigrationReport {
        val leavingNode = state.nodeById(nodeId)
            ?: throw IllegalArgumentException("no such node: $nodeId")

        val perNodeData = fetchPerNodeData(state.availableNodes())
        val total = perNodeData.values.sumOf { it.size }.toLong()

        client.clear(leavingNode)
        state.removeNode(nodeId)
        client.remove(nodeId)

        val nodesById = state.nodes().associateBy { it.nodeId }

        return migrateAllAndReport(total, label = "Removal of '$nodeId'") { tracker ->
            perNodeData.map { (sourceNode, data) ->
                async {
                    val sourceWasRemoved = sourceNode.nodeId == nodeId
                    migrateKeys(
                        keys = data.keys,
                        source = sourceNode,
                        nodesById = nodesById,
                        tracker = tracker,
                        captureValue = { _, key -> data[key] },
                        deleteFromSource = !sourceWasRemoved,
                        skipSameTarget = !sourceWasRemoved
                    )
                }
            }.awaitAll()
        }
    }

    private suspend fun migrateAllAndReport(
        total: Long,
        label: String,
        run: suspend CoroutineScope.(MoveTracker) -> Unit
    ): MigrationReport {
        val tracker = MoveTracker()
        val start = System.currentTimeMillis()
        coroutineScope { run(tracker) }
        val durationMs = System.currentTimeMillis() - start
        val moved = tracker.moved.get()
        val pct = if (total == 0L) 0.0 else moved.toDouble() * 100.0 / total
        logger.info("{}: moved {}/{} keys ({}%) in {}ms", label, moved, total, fmt(pct), durationMs)
        return MigrationReport(total, moved, pct, durationMs, tracker.deltasSnapshot())
    }

    private suspend fun fetchPerNodeKeys(nodes: List<NodeInfo>): Map<NodeInfo, List<String>> = coroutineScope {
        nodes.map { node -> async { node to (client.getKeys(node) ?: emptyList()) } }
            .awaitAll().toMap()
    }

    private suspend fun fetchPerNodeData(nodes: List<NodeInfo>): Map<NodeInfo, Map<String, String>> = coroutineScope {
        nodes.map { node -> async { node to (client.dump(node) ?: emptyMap()) } }
            .awaitAll().toMap()
    }

    private suspend fun migrateKeys(
        keys: Iterable<String>,
        source: NodeInfo,
        nodesById: Map<String, NodeInfo>,
        tracker: MoveTracker,
        captureValue: suspend (NodeInfo, String) -> String?,
        deleteFromSource: Boolean = true,
        skipSameTarget: Boolean = true
    ) = coroutineScope {
        val gate = Semaphore(parallelism)
        keys.map { key ->
            async {
                gate.withPermit {
                    val target = state.routeKeyToNodeId(key) ?: return@withPermit
                    if (skipSameTarget && target == source.nodeId) return@withPermit
                    val targetNode = nodesById[target] ?: return@withPermit
                    val value = captureValue(source, key) ?: return@withPermit
                    val putResp = client.put(targetNode, key, value) ?: return@withPermit
                    if (putResp.status != STATUS_OK) return@withPermit
                    if (deleteFromSource) client.delete(source, key)
                    tracker.recordMove(source.nodeId, target)
                }
            }
        }.awaitAll()
    }

    private suspend fun pullValueFromSource(source: NodeInfo, key: String): String? {
        val resp = client.get(source, key) ?: return null
        if (resp.status != STATUS_OK) return null
        return resp.value
    }

    private fun emptyReport() = MigrationReport(0, 0, 0.0, 0, emptyMap())

    private class MoveTracker {
        val moved = AtomicLong(0)
        private val deltas = ConcurrentHashMap<String, AtomicLong>()

        fun recordMove(from: String, to: String) {
            moved.incrementAndGet()
            deltas.getOrPut(from) { AtomicLong(0) }.decrementAndGet()
            deltas.getOrPut(to) { AtomicLong(0) }.incrementAndGet()
        }

        fun deltasSnapshot(): Map<String, Long> = deltas.mapValues { it.value.get() }
    }
}

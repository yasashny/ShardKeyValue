package com.yasashny.shardkv.router

import com.yasashny.shardkv.common.ClusterInfoPayload
import com.yasashny.shardkv.common.ErrorCode
import com.yasashny.shardkv.common.Message
import com.yasashny.shardkv.common.MessageType
import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.STATUS_OK
import com.yasashny.shardkv.common.StatsPayload
import com.yasashny.shardkv.common.StrategyType
import com.yasashny.shardkv.common.network.ConnectionPool
import com.yasashny.shardkv.common.network.MessageReplier
import com.yasashny.shardkv.common.network.TcpServer
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import kotlin.math.sqrt

class Router(private val port: Int) {
    private val logger = LoggerFactory.getLogger("Router")
    private val pool = ConnectionPool()
    private val state = ClusterState()
    private val client = ShardClient(pool)
    private val migrator = MigrationCoordinator(state, client)
    private val healthChecker = HealthChecker(state, client)
    private val server = TcpServer(port) { msg, replier -> handle(msg, replier) }
    private val controlMutex = Mutex()

    fun start() {
        server.start()
        healthChecker.start()
        logger.info("Router listening on port {}", port)
    }

    fun stop() {
        healthChecker.stop()
        server.stop()
        pool.closeAll()
        logger.info("Router stopped")
    }

    private suspend fun handle(message: Message, replier: MessageReplier) {
        try {
            dispatch(message, replier)
        } catch (e: Exception) {
            logger.error("Unhandled error processing {}", message.type, e)
            replier.reply(Message.error(message, ErrorCode.INTERNAL_ERROR, e.message ?: "internal error"))
        }
    }

    private suspend fun dispatch(message: Message, replier: MessageReplier) {
        when (message.type) {
            MessageType.CLIENT_PUT -> handleSingleKeyOp(message, replier, requireValue = true) { node, key ->
                client.put(node, key, message.value!!)
            }
            MessageType.CLIENT_GET -> handleClientGet(message, replier)
            MessageType.CLIENT_DELETE -> handleSingleKeyOp(message, replier) { node, key ->
                client.delete(node, key)
            }
            MessageType.CLIENT_GET_RANGE -> handleClientGetRange(message, replier)

            MessageType.ADD_NODE -> handleAddNode(message, replier)
            MessageType.REMOVE_NODE -> handleRemoveNode(message, replier)
            MessageType.LIST_NODES, MessageType.CLUSTER_INFO -> handleListNodes(message, replier)
            MessageType.SET_STRATEGY -> handleSetStrategy(message, replier)
            MessageType.SET_VNODES -> handleSetVnodes(message, replier)
            MessageType.SET_RANGES -> handleSetRanges(message, replier)
            MessageType.SET_WEIGHT -> handleSetWeight(message, replier)
            MessageType.MIGRATE_DATA -> handleMigrateData(message, replier)
            MessageType.DUMP_NODE -> handleDumpNode(message, replier)
            MessageType.CLUSTER_DUMP -> handleClusterDump(message, replier)
            MessageType.STATS -> handleStats(message, replier)
            MessageType.RING_INFO -> handleRingInfo(message, replier)

            else -> replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "unsupported type ${message.type}"))
        }
    }

    private suspend fun handleSingleKeyOp(
        message: Message,
        replier: MessageReplier,
        requireValue: Boolean = false,
        op: suspend (NodeInfo, String) -> Message?
    ) {
        val key = message.key
        if (key.isNullOrBlank() || key.contains(' ')) {
            return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "invalid key"))
        }
        if (requireValue && message.value == null) {
            return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "value required"))
        }
        val target = resolveTarget(key, message, replier) ?: return
        val resp = op(target, key)
        if (resp == null) {
            replier.reply(Message.error(message, ErrorCode.NODE_UNAVAILABLE, "no response from ${target.nodeId}"))
        } else {
            replier.reply(resp.copy(requestId = message.requestId, nodeId = target.nodeId, type = MessageType.RESPONSE))
        }
    }

    private suspend fun handleClientGet(message: Message, replier: MessageReplier) {
        handleSingleKeyOp(message, replier) { node, key -> client.get(node, key) }
    }

    private suspend fun handleClientGetRange(message: Message, replier: MessageReplier) {
        val from = message.fromKey
        val to = message.toKey
        if (from == null || to == null) {
            return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "fromKey and toKey required"))
        }
        if (state.activeType() != StrategyType.RANGE) {
            return replier.reply(Message.error(message, ErrorCode.NOT_SUPPORTED, "GET_RANGE only available for range strategy"))
        }
        val candidates = state.shardsForRange(from, to).filter { state.isAvailable(it.nodeId) }
        val merged = java.util.TreeMap<String, String>()
        coroutineScope {
            candidates.map { node -> async { client.getRange(node, from, to) ?: emptyMap() } }
                .awaitAll()
                .forEach { merged.putAll(it) }
        }
        replier.reply(Message.ok(message).copy(rangeResults = merged))
    }

    private suspend fun resolveTarget(key: String, request: Message, replier: MessageReplier): NodeInfo? {
        return when (val r = state.routeToNode(key)) {
            is ClusterState.RouteResult.NoTarget -> {
                replier.reply(Message.error(request, ErrorCode.NO_AVAILABLE_NODES,
                    "no shard for key '$key' (strategy=${state.activeType()})"))
                null
            }
            is ClusterState.RouteResult.Unavailable -> {
                replier.reply(Message.error(request, ErrorCode.NODE_UNAVAILABLE, "shard ${r.nodeId} is unavailable"))
                null
            }
            is ClusterState.RouteResult.Found -> r.node
        }
    }

    private suspend fun handleAddNode(message: Message, replier: MessageReplier) {
        val id = message.nodeId ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "nodeId required"))
        val host = message.host ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "host required"))
        val port = message.port ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "port required"))
        val weight = message.weight ?: 1
        controlOp(message, replier) {
            val node = NodeInfo(id, host, port, weight)
            client.upsert(node)
            client.clear(node)
            state.addNode(node)
            val activeType = state.activeType()
            val report = when (activeType) {
                StrategyType.HASH_MOD_N, StrategyType.CONSISTENT_HASHING -> migrator.migrateForAdd(id)
                StrategyType.RANGE -> null
            }
            logger.info("Added node {} (strategy={}, autoMigrate={})", id, activeType, report != null)
            Message.ok(message).copy(migrationReport = report, message = "node $id added (strategy=$activeType)")
        }
    }

    private suspend fun handleRemoveNode(message: Message, replier: MessageReplier) {
        val id = message.nodeId ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "nodeId required"))
        controlOp(message, replier) {
            val activeType = state.activeType()
            val report = when (activeType) {
                StrategyType.HASH_MOD_N, StrategyType.CONSISTENT_HASHING -> migrator.migrateForRemoval(id)
                StrategyType.RANGE -> { state.removeNode(id); client.remove(id); null }
            }
            logger.info("Removed node {} (strategy={}, autoMigrate={})", id, activeType, report != null)
            Message.ok(message).copy(migrationReport = report, message = "node $id removed")
        }
    }

    private suspend fun handleListNodes(message: Message, replier: MessageReplier) {
        val snap = state.snapshot()
        val payload = ClusterInfoPayload(
            strategy = snap.strategyType,
            vnodes = snap.vnodes,
            rangeBoundaries = snap.boundaries,
            nodes = snap.nodes,
            availability = snap.availability
        )
        replier.reply(Message.ok(message).copy(clusterInfo = payload))
    }

    private suspend fun handleSetStrategy(message: Message, replier: MessageReplier) {
        val strategy = message.strategy
            ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "strategy required"))
        val force = message.force == true
        controlOp(message, replier) {
            if (!force && countAllKeys() > 0) {
                Message.error(message, ErrorCode.INVALID_CONFIG,
                    "strategy switch requires empty storage, pass --force to wipe")
            } else {
                if (force) wipeAllNodes()
                state.setStrategy(strategy)
                logger.info("Strategy switched to {} (force={})", strategy, force)
                Message.ok(message).copy(message = "strategy=$strategy")
            }
        }
    }

    private suspend fun handleSetVnodes(message: Message, replier: MessageReplier) {
        val count = message.vnodesCount
            ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "count required"))
        controlOp(message, replier) {
            state.setVnodes(count)
            val report = if (state.activeType() == StrategyType.CONSISTENT_HASHING) migrator.rebalance() else null
            Message.ok(message).copy(migrationReport = report, message = "vnodes=$count")
        }
    }

    private suspend fun handleSetRanges(message: Message, replier: MessageReplier) {
        val boundaries = message.boundaries
            ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "boundaries required"))
        controlOp(message, replier) {
            state.setBoundaries(boundaries)
            Message.ok(message).copy(message = "boundaries set: $boundaries (run migrateData to redistribute)")
        }
    }

    private suspend fun handleSetWeight(message: Message, replier: MessageReplier) {
        val id = message.nodeId ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "nodeId required"))
        val weight = message.weight ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "weight required"))
        controlOp(message, replier) {
            if (!state.setNodeWeight(id, weight)) {
                Message.error(message, ErrorCode.INVALID_CONFIG, "no such node $id")
            } else {
                val report = if (state.activeType() == StrategyType.CONSISTENT_HASHING) migrator.rebalance() else null
                Message.ok(message).copy(migrationReport = report, message = "weight $id=$weight")
            }
        }
    }

    private suspend fun handleMigrateData(message: Message, replier: MessageReplier) {
        controlOp(message, replier) {
            val report = migrator.rebalance()
            Message.ok(message).copy(migrationReport = report, message = "migration complete")
        }
    }

    private suspend fun handleDumpNode(message: Message, replier: MessageReplier) {
        val id = message.targetNodeId
            ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "targetNodeId required"))
        val node = state.nodeById(id)
            ?: return replier.reply(Message.error(message, ErrorCode.BAD_REQUEST, "no such node $id"))
        val data = client.dump(node)
            ?: return replier.reply(Message.error(message, ErrorCode.NODE_UNAVAILABLE, "no response from $id"))
        replier.reply(Message.ok(message, nodeId = id).copy(data = data))
    }

    private suspend fun handleClusterDump(message: Message, replier: MessageReplier) {
        val combined = LinkedHashMap<String, String>()
        forEachNodeDump(state.nodes()) { node, data ->
            for ((k, v) in data) combined["${node.nodeId}/$k"] = v
        }
        replier.reply(Message.ok(message).copy(data = combined))
    }

    private suspend fun handleStats(message: Message, replier: MessageReplier) {
        val perNode = LinkedHashMap<String, Long>()
        coroutineScope {
            state.nodes().map { node ->
                async { node.nodeId to (client.getKeys(node)?.size?.toLong() ?: 0L) }
            }.awaitAll().forEach { (id, n) -> perNode[id] = n }
        }
        replier.reply(Message.ok(message).copy(stats = computeStats(perNode)))
    }

    private suspend fun handleRingInfo(message: Message, replier: MessageReplier) {
        if (state.activeType() != StrategyType.CONSISTENT_HASHING) {
            return replier.reply(Message.error(message, ErrorCode.NOT_SUPPORTED, "ringInfo only for consistent_hashing"))
        }
        replier.reply(Message.ok(message).copy(ringPositions = state.ringPositions()))
    }

    private suspend fun controlOp(req: Message, replier: MessageReplier, block: suspend () -> Message) {
        val response = controlMutex.withLock {
            try {
                block()
            } catch (e: IllegalArgumentException) {
                Message.error(req, ErrorCode.INVALID_CONFIG, e.message ?: "invalid")
            }
        }
        replier.reply(response)
    }

    private suspend fun forEachNodeDump(
        nodes: List<NodeInfo>,
        consume: (NodeInfo, Map<String, String>) -> Unit
    ) = coroutineScope {
        nodes.map { node -> async { node to (client.dump(node) ?: emptyMap()) } }
            .awaitAll()
            .forEach { (node, data) -> consume(node, data) }
    }

    private suspend fun countAllKeys(): Long = coroutineScope {
        state.availableNodes()
            .map { async { client.getKeys(it)?.size?.toLong() ?: 0L } }
            .awaitAll().sum()
    }

    private suspend fun wipeAllNodes() = coroutineScope {
        state.nodes().map { node -> async { client.clear(node) } }.awaitAll()
    }

    private fun computeStats(perNode: Map<String, Long>): StatsPayload {
        val total = perNode.values.sum()
        val nodeCount = perNode.size
        val mean = if (nodeCount == 0) 0.0 else total.toDouble() / nodeCount
        val variance = if (nodeCount == 0) 0.0 else perNode.values.sumOf { (it - mean) * (it - mean) } / nodeCount
        val stddev = sqrt(variance)
        val maxOverAvg = if (mean == 0.0) 0.0 else (perNode.values.maxOrNull() ?: 0L).toDouble() / mean
        return StatsPayload(perNode, total, mean, stddev, maxOverAvg)
    }
}

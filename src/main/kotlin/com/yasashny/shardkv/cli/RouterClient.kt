package com.yasashny.shardkv.cli

import com.yasashny.shardkv.common.ClusterInfoPayload
import com.yasashny.shardkv.common.ErrorCode
import com.yasashny.shardkv.common.Message
import com.yasashny.shardkv.common.MessageType
import com.yasashny.shardkv.common.MigrationReport
import com.yasashny.shardkv.common.RingPosition
import com.yasashny.shardkv.common.STATUS_OK
import com.yasashny.shardkv.common.StatsPayload
import com.yasashny.shardkv.common.StrategyType
import com.yasashny.shardkv.common.network.TcpClient
import java.util.UUID

class RouterClient(host: String, port: Int) {
    private val client = TcpClient(host, port, connectTimeoutMs = 2000)

    fun connect(): Boolean = client.connect()

    fun close() = client.close()

    suspend fun put(key: String, value: String, timeoutMs: Long = 3000): Result<String> =
        request(Message(MessageType.CLIENT_PUT, requestId(), key = key, value = value), timeoutMs)
            .toResult { "OK -> ${it.nodeId ?: "?"}" }

    suspend fun get(key: String, timeoutMs: Long = 3000): Result<String?> =
        request(Message(MessageType.CLIENT_GET, requestId(), key = key), timeoutMs)
            .toResult(notFound = ErrorCode.KEY_NOT_FOUND) { it.value }

    suspend fun delete(key: String, timeoutMs: Long = 3000): Result<String> =
        request(Message(MessageType.CLIENT_DELETE, requestId(), key = key), timeoutMs)
            .toResult { "OK -> ${it.nodeId ?: "?"}" }

    suspend fun getRange(from: String, to: String, timeoutMs: Long = 5000): Result<Map<String, String>> =
        request(Message(MessageType.CLIENT_GET_RANGE, requestId(), fromKey = from, toKey = to), timeoutMs)
            .toResult { it.rangeResults ?: emptyMap() }

    suspend fun addNode(nodeId: String, host: String, port: Int, weight: Int = 1): Result<MigrationReport?> =
        request(
            Message(MessageType.ADD_NODE, requestId(), nodeId = nodeId, host = host, port = port, weight = weight),
            timeoutMs = 60_000
        ).toResult { it.migrationReport }

    suspend fun removeNode(nodeId: String): Result<MigrationReport?> =
        request(Message(MessageType.REMOVE_NODE, requestId(), nodeId = nodeId), timeoutMs = 60_000)
            .toResult { it.migrationReport }

    suspend fun listNodes(): Result<ClusterInfoPayload> =
        request(Message(MessageType.LIST_NODES, requestId()))
            .toResult { it.clusterInfo!! }

    suspend fun setStrategy(strategy: StrategyType, force: Boolean = false): Result<String> =
        request(
            Message(MessageType.SET_STRATEGY, requestId(), strategy = strategy, force = force),
            timeoutMs = 30_000
        ).toResult { it.message ?: "ok" }

    suspend fun setVnodes(count: Int): Result<MigrationReport?> =
        request(Message(MessageType.SET_VNODES, requestId(), vnodesCount = count), timeoutMs = 60_000)
            .toResult { it.migrationReport }

    suspend fun setRanges(boundaries: List<String>): Result<String> =
        request(Message(MessageType.SET_RANGES, requestId(), boundaries = boundaries))
            .toResult { it.message ?: "ok" }

    suspend fun setWeight(nodeId: String, weight: Int): Result<MigrationReport?> =
        request(Message(MessageType.SET_WEIGHT, requestId(), nodeId = nodeId, weight = weight), timeoutMs = 60_000)
            .toResult { it.migrationReport }

    suspend fun migrateData(): Result<MigrationReport?> =
        request(Message(MessageType.MIGRATE_DATA, requestId()), timeoutMs = 120_000)
            .toResult { it.migrationReport }

    suspend fun stats(): Result<StatsPayload> =
        request(Message(MessageType.STATS, requestId()), timeoutMs = 30_000)
            .toResult { it.stats!! }

    suspend fun ringInfo(): Result<List<RingPosition>> =
        request(Message(MessageType.RING_INFO, requestId()))
            .toResult { it.ringPositions ?: emptyList() }

    suspend fun dumpNode(nodeId: String): Result<Map<String, String>> =
        request(Message(MessageType.DUMP_NODE, requestId(), targetNodeId = nodeId), timeoutMs = 30_000)
            .toResult { it.data ?: emptyMap() }

    suspend fun clusterDump(): Result<Map<String, String>> =
        request(Message(MessageType.CLUSTER_DUMP, requestId()), timeoutMs = 60_000)
            .toResult { it.data ?: emptyMap() }

    private suspend fun request(message: Message, timeoutMs: Long = 5000): Message? {
        if (!client.isConnected() && !client.connect()) return null
        return client.request(message, timeoutMs)
    }

    private fun requestId(): String = UUID.randomUUID().toString()

    private fun <T> Message?.toResult(notFound: ErrorCode? = null, extract: (Message) -> T): Result<T> {
        if (this == null) return Result.failure(IllegalStateException("no response from router"))
        return when {
            status == STATUS_OK -> Result.success(extract(this))
            notFound != null && errorCode == notFound -> {
                @Suppress("UNCHECKED_CAST")
                Result.success(null as T)
            }
            else -> Result.failure(IllegalStateException("[$errorCode] $errorMessage"))
        }
    }
}

package com.yasashny.shardkv.router

import com.yasashny.shardkv.common.ErrorCode
import com.yasashny.shardkv.common.Message
import com.yasashny.shardkv.common.MessageType
import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.STATUS_ERROR
import com.yasashny.shardkv.common.STATUS_OK
import com.yasashny.shardkv.common.network.ConnectionPool
import org.slf4j.LoggerFactory
import java.util.UUID

class ShardClient(private val pool: ConnectionPool) {
    private val logger = LoggerFactory.getLogger(ShardClient::class.java)

    fun upsert(node: NodeInfo) {
        pool.upsert(node.nodeId, node.host, node.port)
    }

    fun remove(nodeId: String) = pool.remove(nodeId)

    suspend fun put(node: NodeInfo, key: String, value: String, timeoutMs: Long = Defaults.SHARD_RPC_TIMEOUT_MS): Message? =
        send(node, MessageType.SHARD_PUT, key = key, value = value, timeoutMs = timeoutMs)

    suspend fun get(node: NodeInfo, key: String, timeoutMs: Long = Defaults.SHARD_RPC_TIMEOUT_MS): Message? =
        send(node, MessageType.SHARD_GET, key = key, timeoutMs = timeoutMs)

    suspend fun delete(node: NodeInfo, key: String, timeoutMs: Long = Defaults.SHARD_RPC_TIMEOUT_MS): Message? =
        send(node, MessageType.SHARD_DELETE, key = key, timeoutMs = timeoutMs)

    suspend fun getKeys(node: NodeInfo, timeoutMs: Long = Defaults.SHARD_BULK_TIMEOUT_MS): List<String>? {
        val resp = send(node, MessageType.SHARD_GET_KEYS, timeoutMs = timeoutMs) ?: return null
        if (resp.status != STATUS_OK) return null
        return resp.keys ?: emptyList()
    }

    suspend fun getRange(
        node: NodeInfo,
        from: String,
        to: String,
        timeoutMs: Long = Defaults.SHARD_BULK_TIMEOUT_MS
    ): Map<String, String>? {
        val resp = send(node, MessageType.SHARD_GET_RANGE, fromKey = from, toKey = to, timeoutMs = timeoutMs)
            ?: return null
        if (resp.status != STATUS_OK) return null
        return resp.rangeResults ?: emptyMap()
    }

    suspend fun dump(node: NodeInfo, timeoutMs: Long = Defaults.SHARD_BULK_TIMEOUT_MS): Map<String, String>? {
        val resp = send(node, MessageType.SHARD_DUMP, timeoutMs = timeoutMs) ?: return null
        if (resp.status != STATUS_OK) return null
        return resp.data ?: emptyMap()
    }

    suspend fun ping(node: NodeInfo, timeoutMs: Long = Defaults.HEALTH_CHECK_TIMEOUT_MS): Boolean {
        val resp = send(node, MessageType.SHARD_PING, timeoutMs = timeoutMs)
        return resp != null && resp.status == STATUS_OK
    }

    suspend fun clear(node: NodeInfo, timeoutMs: Long = Defaults.SHARD_BULK_TIMEOUT_MS): Boolean {
        val resp = send(node, MessageType.SHARD_CLEAR, timeoutMs = timeoutMs)
        return resp != null && resp.status == STATUS_OK
    }

    private suspend fun send(
        node: NodeInfo,
        type: MessageType,
        key: String? = null,
        value: String? = null,
        fromKey: String? = null,
        toKey: String? = null,
        timeoutMs: Long
    ): Message? {
        val client = pool.upsert(node.nodeId, node.host, node.port)
        val msg = Message(
            type = type,
            requestId = UUID.randomUUID().toString(),
            key = key,
            value = value,
            fromKey = fromKey,
            toKey = toKey
        )
        return try {
            client.request(msg, timeoutMs)
        } catch (e: Exception) {
            logger.warn("ShardClient request failed to {}: {}", node.nodeId, e.message)
            errorEnvelope("connection failure to ${node.nodeId}")
        }
    }

    private fun errorEnvelope(reason: String) = Message(
        type = MessageType.RESPONSE,
        status = STATUS_ERROR,
        errorCode = ErrorCode.NODE_UNAVAILABLE,
        errorMessage = reason
    )
}

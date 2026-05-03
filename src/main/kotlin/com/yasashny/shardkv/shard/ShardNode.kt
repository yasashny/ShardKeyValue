package com.yasashny.shardkv.shard

import com.yasashny.shardkv.common.ErrorCode
import com.yasashny.shardkv.common.Message
import com.yasashny.shardkv.common.MessageType
import com.yasashny.shardkv.common.network.MessageReplier
import com.yasashny.shardkv.common.network.TcpServer
import org.slf4j.LoggerFactory

class ShardNode(
    private val nodeId: String,
    private val port: Int
) {
    private val logger = LoggerFactory.getLogger("ShardNode[$nodeId]")
    private val store = KvStore()
    private val server = TcpServer(port) { msg, replier -> handle(msg, replier) }

    fun start() {
        server.start()
        logger.info("ShardNode '{}' started on port {}", nodeId, port)
    }

    fun stop() {
        server.stop()
        logger.info("ShardNode '{}' stopped", nodeId)
    }

    private suspend fun handle(message: Message, replier: MessageReplier) {
        val response = when (message.type) {
            MessageType.SHARD_PUT -> handlePut(message)
            MessageType.SHARD_GET -> handleGet(message)
            MessageType.SHARD_DELETE -> handleDelete(message)
            MessageType.SHARD_GET_KEYS -> ok(message).copy(keys = store.keys())
            MessageType.SHARD_GET_RANGE -> handleGetRange(message)
            MessageType.SHARD_DUMP -> ok(message).copy(data = store.snapshot())
            MessageType.SHARD_PING -> ok(message)
            MessageType.SHARD_CLEAR -> { store.clear(); ok(message) }
            else -> error(message, ErrorCode.BAD_REQUEST, "unsupported type ${message.type}")
        }
        replier.reply(response)
    }

    private fun handleGetRange(message: Message): Message {
        val from = message.fromKey ?: return error(message, ErrorCode.BAD_REQUEST, "fromKey required")
        val to = message.toKey ?: return error(message, ErrorCode.BAD_REQUEST, "toKey required")
        return ok(message).copy(rangeResults = store.rangeSnapshot(from, to))
    }

    private fun handlePut(message: Message): Message {
        val key = message.key
        val value = message.value
        if (key.isNullOrBlank() || key.contains(' ') || value == null) {
            return error(message, ErrorCode.BAD_REQUEST, "key/value invalid")
        }
        store.put(key, value)
        return ok(message)
    }

    private fun handleGet(message: Message): Message {
        val key = message.key ?: return error(message, ErrorCode.BAD_REQUEST, "key required")
        val v = store.get(key) ?: return error(message, ErrorCode.KEY_NOT_FOUND, "no such key")
        return ok(message).copy(value = v)
    }

    private fun handleDelete(message: Message): Message {
        val key = message.key ?: return error(message, ErrorCode.BAD_REQUEST, "key required")
        return if (store.delete(key)) ok(message)
        else error(message, ErrorCode.KEY_NOT_FOUND, "no such key")
    }

    private fun ok(req: Message) = Message.ok(req, nodeId = nodeId)
    private fun error(req: Message, code: ErrorCode, msg: String) = Message.error(req, code, msg, nodeId = nodeId)
}

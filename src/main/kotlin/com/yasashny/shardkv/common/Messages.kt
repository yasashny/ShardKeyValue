package com.yasashny.shardkv.common

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.util.Locale

@Serializable
enum class StrategyType {
    @SerialName("range") RANGE,
    @SerialName("hash_mod_n") HASH_MOD_N,
    @SerialName("consistent_hashing") CONSISTENT_HASHING;

    companion object {
        fun fromCliName(name: String): StrategyType? = when (name.lowercase()) {
            "range" -> RANGE
            "hash_mod_n", "hashmodn" -> HASH_MOD_N
            "consistent_hashing", "consistenthashing", "ch" -> CONSISTENT_HASHING
            else -> null
        }
    }
}

enum class MessageType {
    CLIENT_PUT,
    CLIENT_GET,
    CLIENT_DELETE,
    CLIENT_GET_RANGE,

    ADD_NODE,
    REMOVE_NODE,
    LIST_NODES,
    SET_STRATEGY,
    SET_VNODES,
    SET_RANGES,
    SET_WEIGHT,
    MIGRATE_DATA,
    CLUSTER_INFO,
    DUMP_NODE,
    CLUSTER_DUMP,
    STATS,
    RING_INFO,

    SHARD_PUT,
    SHARD_GET,
    SHARD_DELETE,
    SHARD_GET_KEYS,
    SHARD_GET_RANGE,
    SHARD_DUMP,
    SHARD_PING,
    SHARD_CLEAR,

    RESPONSE
}

enum class ErrorCode {
    KEY_NOT_FOUND,
    NO_AVAILABLE_NODES,
    INVALID_CONFIG,
    BAD_REQUEST,
    NODE_UNAVAILABLE,
    INTERNAL_ERROR,
    NOT_SUPPORTED
}

@Serializable
data class NodeInfo(
    val nodeId: String,
    val host: String,
    val port: Int,
    val weight: Int = 1
)

@Serializable
data class RingPosition(
    val token: Long,
    val nodeId: String,
    val vnodeIndex: Int
)

@Serializable
data class ClusterInfoPayload(
    val strategy: StrategyType,
    val vnodes: Int,
    val rangeBoundaries: List<String>,
    val nodes: List<NodeInfo>,
    val availability: Map<String, Boolean>
)

@Serializable
data class StatsPayload(
    val perNodeKeyCount: Map<String, Long>,
    val totalKeys: Long,
    val mean: Double,
    val stddev: Double,
    val maxOverAvg: Double
)

@Serializable
data class MigrationReport(
    val totalKeys: Long,
    val movedKeys: Long,
    val percentage: Double,
    val durationMs: Long,
    val perNodeDelta: Map<String, Long>
)

@Serializable
data class Message(
    val type: MessageType,
    val requestId: String? = null,

    val key: String? = null,
    val value: String? = null,
    val fromKey: String? = null,
    val toKey: String? = null,
    val keys: List<String>? = null,
    val data: Map<String, String>? = null,
    val rangeResults: Map<String, String>? = null,

    val nodeId: String? = null,
    val host: String? = null,
    val port: Int? = null,
    val weight: Int? = null,
    val strategy: StrategyType? = null,
    @SerialName("count") val vnodesCount: Int? = null,
    val boundaries: List<String>? = null,
    val targetNodeId: String? = null,
    val force: Boolean? = null,

    val status: String? = null,
    val errorCode: ErrorCode? = null,
    val errorMessage: String? = null,

    val clusterInfo: ClusterInfoPayload? = null,
    val stats: StatsPayload? = null,
    val migrationReport: MigrationReport? = null,
    val ringPositions: List<RingPosition>? = null,
    val message: String? = null
) {
    companion object {
        fun ok(req: Message, nodeId: String? = null): Message = Message(
            type = MessageType.RESPONSE,
            requestId = req.requestId,
            status = STATUS_OK,
            nodeId = nodeId
        )

        fun error(req: Message, code: ErrorCode, msg: String, nodeId: String? = null): Message = Message(
            type = MessageType.RESPONSE,
            requestId = req.requestId,
            status = STATUS_ERROR,
            errorCode = code,
            errorMessage = msg,
            nodeId = nodeId
        )
    }
}

object JsonConfig {
    val json: Json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = false
        isLenient = true
    }
}

fun Message.toJsonLine(): String = JsonConfig.json.encodeToString(Message.serializer(), this) + "\n"

fun String.toMessage(): Message = JsonConfig.json.decodeFromString(Message.serializer(), this.trim())

fun fmt(value: Double, pattern: String = "%.2f"): String = String.format(Locale.ROOT, pattern, value)

const val STATUS_OK = "OK"
const val STATUS_ERROR = "ERROR"

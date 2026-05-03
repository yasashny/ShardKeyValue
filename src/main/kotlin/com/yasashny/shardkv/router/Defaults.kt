package com.yasashny.shardkv.router

object Defaults {
    const val ROUTER_PORT = 8000
    const val ROUTER_HOST = "localhost"
    const val VNODES = 3
    const val HEALTH_CHECK_INTERVAL_MS = 5_000L
    const val HEALTH_CHECK_TIMEOUT_MS = 1_500L
    const val SHARD_RPC_TIMEOUT_MS = 3_000L
    const val SHARD_BULK_TIMEOUT_MS = 5_000L
    const val MIGRATION_PARALLELISM = 8
}

package com.yasashny.shardkv.router

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory

class HealthChecker(
    private val state: ClusterState,
    private val client: ShardClient,
    private val intervalMs: Long = Defaults.HEALTH_CHECK_INTERVAL_MS
) {
    private val logger = LoggerFactory.getLogger(HealthChecker::class.java)
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private var job: Job? = null

    fun start() {
        job = scope.launch {
            while (isActive) {
                runCheck()
                delay(intervalMs)
            }
        }
    }

    fun stop() {
        job?.cancel()
        scope.cancel()
    }

    private suspend fun runCheck() = coroutineScope {
        state.nodes()
            .map { node ->
                async {
                    val ok = client.ping(node, timeoutMs = Defaults.HEALTH_CHECK_TIMEOUT_MS)
                    val previous = state.isAvailable(node.nodeId)
                    if (ok != previous) {
                        logger.info("Node {} availability: {} -> {}", node.nodeId, previous, ok)
                    }
                    state.markAvailable(node.nodeId, ok)
                }
            }
            .awaitAll()
    }
}

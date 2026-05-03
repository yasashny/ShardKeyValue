package com.yasashny.shardkv.shard

import org.slf4j.LoggerFactory
import kotlin.system.exitProcess

private val logger = LoggerFactory.getLogger("ShardNodeMain")

fun main(args: Array<String>) {
    if (args.size != 2) {
        System.err.println("Usage: shard-node <nodeId> <port>")
        exitProcess(1)
    }
    val nodeId = args[0]
    val port = args[1].toIntOrNull() ?: run {
        System.err.println("Invalid port: ${args[1]}")
        exitProcess(1)
    }
    val node = ShardNode(nodeId, port)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("Shutting down ShardNode '{}'", nodeId)
        node.stop()
    })
    node.start()
    Thread.currentThread().join()
}

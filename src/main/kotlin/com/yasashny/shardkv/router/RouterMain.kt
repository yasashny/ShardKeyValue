package com.yasashny.shardkv.router

import org.slf4j.LoggerFactory
import kotlin.system.exitProcess

private val logger = LoggerFactory.getLogger("RouterMain")

fun main(args: Array<String>) {
    if (args.size != 1) {
        System.err.println("Usage: router <port>")
        exitProcess(1)
    }
    val port = args[0].toIntOrNull() ?: run {
        System.err.println("Invalid port: ${args[0]}")
        exitProcess(1)
    }
    val router = Router(port)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("Shutting down Router")
        router.stop()
    })
    router.start()
    Thread.currentThread().join()
}

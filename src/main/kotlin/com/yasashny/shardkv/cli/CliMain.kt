package com.yasashny.shardkv.cli

import com.yasashny.shardkv.benchmark.BenchmarkRunner
import com.yasashny.shardkv.common.StrategyType
import com.yasashny.shardkv.router.Defaults
import kotlinx.coroutines.runBlocking
import java.io.BufferedReader
import java.io.InputStreamReader

fun main(args: Array<String>) {
    var host = Defaults.ROUTER_HOST
    var port = Defaults.ROUTER_PORT
    var i = 0
    while (i < args.size) {
        when (args[i]) {
            "--host" -> { host = args[i + 1]; i += 2 }
            "--port" -> { port = args[i + 1].toInt(); i += 2 }
            else -> i++
        }
    }
    val client = RouterClient(host, port)
    if (!client.connect()) {
        System.err.println("Failed to connect to router at $host:$port")
        return
    }

    Runtime.getRuntime().addShutdownHook(Thread { client.close() })

    println("=== Sharded KV CLI === (router=$host:$port)")
    println("Type 'help' for commands.")

    val reader = BufferedReader(InputStreamReader(System.`in`))
    while (true) {
        print("> ")
        val line = reader.readLine() ?: break
        val trimmed = line.trim()
        if (trimmed.isBlank()) continue
        val parts = CommandParser.parse(trimmed)
        val cmd = parts.first().lowercase()
        val args0 = parts.drop(1)
        try {
            val keepGoing = runBlocking { dispatch(client, cmd, args0) }
            if (!keepGoing) break
        } catch (e: Exception) {
            println("error: ${e.message}")
        }
    }

    client.close()
    println("Bye!")
}

private suspend fun dispatch(client: RouterClient, cmd: String, args: List<String>): Boolean {
    when (cmd) {
        "exit", "quit" -> return false
        "help" -> printHelp()

        "addnode" -> doAddNode(client, args)
        "removenode" -> doRemoveNode(client, args)
        "listnodes" -> {
            client.listNodes().fold(
                onSuccess = { CliPrinter.printClusterInfo(it) },
                onFailure = { println("error: ${it.message}") }
            )
        }
        "setstrategy" -> doSetStrategy(client, args)
        "setranges" -> doSetRanges(client, args)
        "setvnodes" -> doSetVnodes(client, args)
        "setweight" -> doSetWeight(client, args)
        "migratedata" -> {
            client.migrateData().fold(
                onSuccess = { CliPrinter.printMigrationReport(it) },
                onFailure = { println("error: ${it.message}") }
            )
        }

        "put" -> doPut(client, args)
        "get" -> doGet(client, args)
        "delete" -> doDelete(client, args)
        "getrange" -> doGetRange(client, args)

        "dump" -> doDump(client, args)
        "clusterdump" -> doClusterDump(client)
        "stats" -> {
            client.stats().fold(
                onSuccess = { CliPrinter.printStats(it) },
                onFailure = { println("error: ${it.message}") }
            )
        }
        "ringinfo" -> {
            client.ringInfo().fold(
                onSuccess = { CliPrinter.printRingInfo(it) },
                onFailure = { println("error: ${it.message}") }
            )
        }

        "loadkeys" -> doLoadKeys(client, args)

        "benchmark" -> BenchmarkRunner.run(client, args)

        else -> println("unknown command: $cmd (type 'help')")
    }
    return true
}

private suspend fun doAddNode(client: RouterClient, args: List<String>) {
    if (args.size < 3) {
        println("usage: addNode <nodeId> <host> <port> [weight]")
        return
    }
    val port = args[2].toIntOrNull() ?: return println("invalid port")
    val weight = args.getOrNull(3)?.toIntOrNull() ?: 1
    client.addNode(args[0], args[1], port, weight).fold(
        onSuccess = {
            println("OK: node ${args[0]} added at ${args[1]}:$port (weight=$weight)")
            CliPrinter.printMigrationReport(it)
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doRemoveNode(client: RouterClient, args: List<String>) {
    if (args.isEmpty()) return println("usage: removeNode <nodeId>")
    client.removeNode(args[0]).fold(
        onSuccess = {
            println("OK: node ${args[0]} removed")
            CliPrinter.printMigrationReport(it)
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doSetStrategy(client: RouterClient, args: List<String>) {
    if (args.isEmpty()) return println("usage: setStrategy range|hash_mod_n|consistent_hashing [--force]")
    val type = StrategyType.fromCliName(args[0]) ?: return println("unknown strategy: ${args[0]}")
    val force = args.contains("--force")
    client.setStrategy(type, force).fold(
        onSuccess = { println("OK: $it") },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doSetRanges(client: RouterClient, args: List<String>) {
    if (args.isEmpty()) return println("usage: setRanges <b1> <b2> ...")
    client.setRanges(args).fold(
        onSuccess = { println("OK: $it") },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doSetVnodes(client: RouterClient, args: List<String>) {
    if (args.isEmpty()) return println("usage: setVnodes <count>")
    val count = args[0].toIntOrNull() ?: return println("invalid count")
    client.setVnodes(count).fold(
        onSuccess = {
            println("OK: vnodes=$count")
            CliPrinter.printMigrationReport(it)
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doSetWeight(client: RouterClient, args: List<String>) {
    if (args.size < 2) return println("usage: setWeight <nodeId> <weight>")
    val w = args[1].toIntOrNull() ?: return println("invalid weight")
    client.setWeight(args[0], w).fold(
        onSuccess = {
            println("OK: weight ${args[0]}=$w")
            CliPrinter.printMigrationReport(it)
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doPut(client: RouterClient, args: List<String>) {
    if (args.size < 2) return println("usage: put <key> <value>")
    val value = args.drop(1).joinToString(" ")
    client.put(args[0], value).fold(
        onSuccess = { println(it) },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doGet(client: RouterClient, args: List<String>) {
    if (args.isEmpty()) return println("usage: get <key>")
    client.get(args[0]).fold(
        onSuccess = { v -> if (v == null) println("(not found)") else println(v) },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doDelete(client: RouterClient, args: List<String>) {
    if (args.isEmpty()) return println("usage: delete <key>")
    client.delete(args[0]).fold(
        onSuccess = { println(it) },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doGetRange(client: RouterClient, args: List<String>) {
    if (args.size < 2) return println("usage: getRange <fromKey> <toKey>")
    client.getRange(args[0], args[1]).fold(
        onSuccess = { map ->
            println("found ${map.size} keys in [${args[0]}..${args[1]})")
            map.toSortedMap().forEach { (k, v) -> println("  $k -> $v") }
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doDump(client: RouterClient, args: List<String>) {
    val targetIdx = args.indexOf("--target")
    if (targetIdx == -1 || targetIdx + 1 >= args.size) {
        return println("usage: dump --target <nodeId>")
    }
    val nodeId = args[targetIdx + 1]
    client.dumpNode(nodeId).fold(
        onSuccess = { data ->
            println("Node $nodeId has ${data.size} keys:")
            data.toSortedMap().forEach { (k, v) -> println("  $k -> $v") }
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doClusterDump(client: RouterClient) {
    client.clusterDump().fold(
        onSuccess = { data ->
            println("Cluster dump (${data.size} keys):")
            data.toSortedMap().forEach { (k, v) -> println("  $k -> $v") }
        },
        onFailure = { println("error: ${it.message}") }
    )
}

private suspend fun doLoadKeys(client: RouterClient, args: List<String>) {
    if (args.size < 2) return println("usage: loadKeys <prefix> <count> [valuePrefix]")
    val prefix = args[0]
    val count = args[1].toIntOrNull() ?: return println("invalid count")
    val vp = args.getOrNull(2) ?: "v"

    var ok = 0
    var fail = 0
    val start = System.currentTimeMillis()
    for (i in 1..count) {
        val k = "$prefix${"%06d".format(i)}"
        val v = "$vp$i"
        val r = client.put(k, v)
        if (r.isSuccess) ok++ else fail++
    }
    val durationMs = System.currentTimeMillis() - start
    println("loadKeys: ok=$ok fail=$fail in ${durationMs}ms")
}

private fun printHelp() {
    println("""
        Cluster:
          addNode <nodeId> <host> <port> [weight]
          removeNode <nodeId>
          listNodes
          setStrategy range|hash_mod_n|consistent_hashing [--force]
          setRanges <b1> <b2> ...           (range strategy only)
          setVnodes <count>                  (consistent_hashing)
          setWeight <nodeId> <weight>        (consistent_hashing — bonus)
          migrateData                        (manual rebalance)

        Data:
          put <key> <value>
          get <key>
          delete <key>
          getRange <fromKey> <toKey>         (range strategy — bonus)
          loadKeys <prefix> <count> [valuePrefix]

        Debug:
          dump --target <nodeId>
          clusterDump
          stats
          ringInfo                           (consistent_hashing)

        Benchmarks:
          benchmark --part A|B|C|all [--csv <path>]
          benchmark --strategy <s> --keys <n> --threads <t> --putRatio <r> [--ops <n>]

        Misc:
          help
          exit | quit
    """.trimIndent())
}

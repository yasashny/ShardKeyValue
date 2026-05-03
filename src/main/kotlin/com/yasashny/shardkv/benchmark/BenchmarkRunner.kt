package com.yasashny.shardkv.benchmark

import com.yasashny.shardkv.cli.RouterClient
import com.yasashny.shardkv.common.NodeInfo
import com.yasashny.shardkv.common.StrategyType
import com.yasashny.shardkv.common.fmt
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import java.io.File
import java.util.concurrent.atomic.AtomicLong

object BenchmarkRunner {

    fun run(client: RouterClient, args: List<String>) {
        val opts = parseOpts(args)
        when (opts.part) {
            "A" -> runBlocking { runPartA(client, opts) }
            "B" -> runBlocking { runPartB(client, opts) }
            "C" -> runBlocking { runPartC(client, opts) }
            "all" -> runBlocking {
                runPartA(client, opts)
                runPartC(client, opts)
                runPartB(client, opts)
            }
            null -> runBlocking { runOneOff(client, opts) }
            else -> println("unknown --part: ${opts.part}")
        }
    }

    private suspend fun runPartA(client: RouterClient, opts: Opts) {
        val results = mutableListOf<BenchmarkResult>()
        val strategies = listOf(StrategyType.RANGE, StrategyType.HASH_MOD_N, StrategyType.CONSISTENT_HASHING)
        val ratios = listOf(0.8, 0.2)
        val keys = opts.keys ?: 10_000
        val threads = opts.threads ?: 16
        val ops = opts.ops ?: 5_000

        for (strat in strategies) {
            for (ratio in ratios) {
                println("\n=== Part A: strategy=$strat, putRatio=$ratio, keys=$keys, threads=$threads, ops=$ops ===")
                ensureStrategy(client, strat, vnodes = 150, force = true)
                preloadKeys(client, keys)
                val r = runMixedWorkload(client, strat.name, "A_putRatio=$ratio", keys, threads, ops, ratio)
                results.add(r)
            }
        }
        appendResults(opts.csvPath ?: defaultCsv("partA"), results)
    }

    private suspend fun runPartB(client: RouterClient, opts: Opts) {
        val extraShard = opts.extraShard
        if (extraShard == null) {
            println("Part B requires --extra-shard <id>:<host>:<port> (the 5th shard to add)")
            return
        }
        val keys = opts.keys ?: 10_000
        val iterations = opts.iterations ?: 3
        val results = mutableListOf<BenchmarkResult>()
        for (strat in listOf(StrategyType.RANGE, StrategyType.HASH_MOD_N, StrategyType.CONSISTENT_HASHING)) {
            for (iter in 1..iterations) {
                println("\n=== Part B [$iter/$iterations]: strategy=$strat, keys=$keys, scenario=addNode ${extraShard.nodeId} ===")
                results.add(runAddNodeScenario(client, strat, keys, extraShard, iter))

                println("\n=== Part B [$iter/$iterations]: strategy=$strat, keys=$keys, scenario=removeNode ${extraShard.nodeId} ===")
                results.add(runRemoveNodeScenario(client, strat, keys, extraShard, iter))
            }
        }
        appendResults(opts.csvPath ?: defaultCsv("partB"), results)
    }

    private suspend fun runAddNodeScenario(
        client: RouterClient,
        strat: StrategyType,
        keys: Int,
        extraShard: NodeInfo,
        iter: Int
    ): BenchmarkResult {
        val cluster = client.listNodes().getOrNull()
        if (cluster?.nodes?.any { it.nodeId == extraShard.nodeId } == true) {
            client.removeNode(extraShard.nodeId).getOrNull()
        }
        ensureStrategy(client, strat, vnodes = 150, force = true)
        preloadKeys(client, keys)
        if (strat == StrategyType.RANGE) {
            val info = client.listNodes().getOrThrow()
            val perBoundary = keyAtPercentile(keys, info.nodes.size, info.nodes.size - 1)
            client.setRanges(perBoundary).getOrThrow()
            client.migrateData().getOrNull()
        }

        val totalBefore = client.stats().getOrThrow().totalKeys
        val tStart = System.currentTimeMillis()
        val addReport = client.addNode(extraShard.nodeId, extraShard.host, extraShard.port).getOrThrow()
        val finalReport = if (strat == StrategyType.RANGE) {
            val info = client.listNodes().getOrThrow()
            val newBoundaries = keyAtPercentile(keys, info.nodes.size, info.nodes.size - 1)
            client.setRanges(newBoundaries).getOrThrow()
            client.migrateData().getOrThrow()
        } else {
            addReport
        }
        val tDur = System.currentTimeMillis() - tStart
        val moved = finalReport?.movedKeys ?: 0L
        val pct = if (totalBefore == 0L) 0.0 else moved.toDouble() * 100.0 / totalBefore
        println("[add iter=$iter] strategy=$strat: moved=$moved/$totalBefore (${fmt(pct)}%) in ${tDur}ms")

        return BenchmarkResult(
            part = "B", strategy = strat.name, workload = "addNode#$iter",
            keys = totalBefore, threads = 1, ops = 0,
            opsPerSecond = 0.0, avgLatencyMs = 0.0,
            p50Ms = 0.0, p95Ms = 0.0, p99Ms = 0.0,
            migrationPct = pct, migrationDurationMs = tDur,
            stddevOverMean = 0.0, maxOverAvg = 0.0
        )
    }

    private suspend fun runRemoveNodeScenario(
        client: RouterClient,
        strat: StrategyType,
        keys: Int,
        extraShard: NodeInfo,
        iter: Int
    ): BenchmarkResult {

        val totalBefore = client.stats().getOrThrow().totalKeys
        val tStart = System.currentTimeMillis()

        val (movedKeys, finalDur) = if (strat == StrategyType.RANGE) {

            client.removeNode(extraShard.nodeId).getOrThrow()
            val info = client.listNodes().getOrThrow()
            val newBoundaries = keyAtPercentile(keys, info.nodes.size, info.nodes.size - 1)
            client.setRanges(newBoundaries).getOrThrow()
            val rep = client.migrateData().getOrThrow()
            val dur = System.currentTimeMillis() - tStart
            (rep?.movedKeys ?: 0L) to dur
        } else {
            val rep = client.removeNode(extraShard.nodeId).getOrThrow()
            val dur = System.currentTimeMillis() - tStart
            (rep?.movedKeys ?: 0L) to dur
        }
        val pct = if (totalBefore == 0L) 0.0 else movedKeys.toDouble() * 100.0 / totalBefore
        println("[remove iter=$iter] strategy=$strat: moved=$movedKeys/$totalBefore (${fmt(pct)}%) in ${finalDur}ms")

        return BenchmarkResult(
            part = "B", strategy = strat.name, workload = "removeNode#$iter",
            keys = totalBefore, threads = 1, ops = 0,
            opsPerSecond = 0.0, avgLatencyMs = 0.0,
            p50Ms = 0.0, p95Ms = 0.0, p99Ms = 0.0,
            migrationPct = pct, migrationDurationMs = finalDur,
            stddevOverMean = 0.0, maxOverAvg = 0.0
        )
    }

    private suspend fun runPartC(client: RouterClient, opts: Opts) {
        val results = mutableListOf<BenchmarkResult>()
        val keys = opts.keys ?: 10_000
        val vnodesValues = listOf(1, 3, 50, 150)
        for (v in vnodesValues) {
            println("\n=== Part C: vnodes=$v, keys=$keys ===")
            ensureStrategy(client, StrategyType.CONSISTENT_HASHING, vnodes = v, force = true)
            preloadKeys(client, keys)
            val stats = client.stats().getOrThrow()
            val so = if (stats.mean == 0.0) 0.0 else stats.stddev / stats.mean
            println("vnodes=$v: stddev=${fmt(stats.stddev)} mean=${fmt(stats.mean)} stddev/mean=${fmt(so, "%.4f")} max/avg=${fmt(stats.maxOverAvg, "%.4f")}")
            results.add(BenchmarkResult(
                part = "C",
                strategy = "CONSISTENT_HASHING",
                workload = "vnodes=$v",
                keys = stats.totalKeys,
                threads = 1,
                ops = 0,
                opsPerSecond = 0.0,
                avgLatencyMs = 0.0,
                p50Ms = 0.0,
                p95Ms = 0.0,
                p99Ms = 0.0,
                migrationPct = 0.0,
                migrationDurationMs = 0,
                stddevOverMean = so,
                maxOverAvg = stats.maxOverAvg
            ))
        }
        appendResults(opts.csvPath ?: defaultCsv("partC"), results)
    }

    private suspend fun runOneOff(client: RouterClient, opts: Opts) {
        val strat = opts.strategy ?: StrategyType.HASH_MOD_N
        val keys = opts.keys ?: 1_000
        val threads = opts.threads ?: 8
        val ops = opts.ops ?: 1_000
        val ratio = opts.putRatio ?: 0.5
        ensureStrategy(client, strat, vnodes = opts.vnodes ?: 150, force = true)
        preloadKeys(client, keys)
        val r = runMixedWorkload(client, strat.name, "oneoff", keys, threads, ops, ratio)
        appendResults(opts.csvPath ?: defaultCsv("oneoff"), listOf(r))
    }

    private suspend fun ensureStrategy(client: RouterClient, strategy: StrategyType, vnodes: Int, force: Boolean) {

        client.setStrategy(strategy, force = force).getOrThrow()
        if (strategy == StrategyType.CONSISTENT_HASHING) {
            client.setVnodes(vnodes).getOrThrow()
        }
        if (strategy == StrategyType.RANGE) {

            val info = client.listNodes().getOrThrow()
            val n = info.nodes.size
            if (n > 1) {
                val boundaries = (1 until n).map { i ->

                    "k_%06d".format((10_000 * i / n))
                }
                client.setRanges(boundaries).getOrThrow()
            }
        }
    }

    private suspend fun preloadKeys(client: RouterClient, count: Int) {

        val concurrency = 32
        val semaphore = Semaphore(concurrency)
        coroutineScope {
            (1..count).map { i ->
                async {
                    semaphore.withPermit {
                        client.put("k_%06d".format(i), "v$i")
                    }
                }
            }.awaitAll()
        }
    }

    private suspend fun runMixedWorkload(
        client: RouterClient,
        strategyName: String,
        workload: String,
        loadedKeys: Int,
        threads: Int,
        opsPerThread: Int,
        putRatio: Double
    ): BenchmarkResult {
        val totalOps = threads * opsPerThread
        val latencies = LongArray(totalOps)
        val counter = AtomicLong(0)
        val tStart = System.nanoTime()
        coroutineScope {
            (0 until threads).map { tid ->
                async {
                    val rnd = java.util.Random(tid.toLong() + 17)
                    repeat(opsPerThread) {
                        val isPut = rnd.nextDouble() < putRatio
                        val keyIdx = rnd.nextInt(loadedKeys) + 1
                        val key = "k_%06d".format(keyIdx)
                        val opStart = System.nanoTime()
                        val ok = if (isPut) {
                            client.put(key, "v$keyIdx-${System.nanoTime()}").isSuccess
                        } else {
                            client.get(key).isSuccess
                        }
                        val opEnd = System.nanoTime()
                        if (ok) {
                            val idx = counter.getAndIncrement()
                            if (idx < latencies.size) latencies[idx.toInt()] = opEnd - opStart
                        }
                    }
                }
            }.awaitAll()
        }
        val tEnd = System.nanoTime()
        val durationMs = (tEnd - tStart) / 1_000_000
        val successful = counter.get().toInt().coerceAtMost(latencies.size)
        val arr = latencies.sliceArray(0 until successful).also { it.sort() }
        val avgMs = if (arr.isEmpty()) 0.0 else arr.map { it / 1e6 }.average()
        val p50 = pct(arr, 0.50)
        val p95 = pct(arr, 0.95)
        val p99 = pct(arr, 0.99)
        val opsPerSec = if (durationMs == 0L) 0.0 else successful * 1000.0 / durationMs

        val stats = client.stats().getOrNull()
        val so = if (stats == null || stats.mean == 0.0) 0.0 else stats.stddev / stats.mean

        println("strategy=$strategyName workload=$workload ops=$successful/$totalOps duration=${durationMs}ms throughput=${fmt(opsPerSec, "%.1f")} ops/sec avg=${fmt(avgMs)}ms p50=${fmt(p50)}ms p95=${fmt(p95)}ms p99=${fmt(p99)}ms")
        return BenchmarkResult(
            part = "A",
            strategy = strategyName,
            workload = workload,
            keys = loadedKeys.toLong(),
            threads = threads,
            ops = successful,
            opsPerSecond = opsPerSec,
            avgLatencyMs = avgMs,
            p50Ms = p50,
            p95Ms = p95,
            p99Ms = p99,
            migrationPct = 0.0,
            migrationDurationMs = 0,
            stddevOverMean = so,
            maxOverAvg = stats?.maxOverAvg ?: 0.0
        )
    }

    private fun pct(sortedNanos: LongArray, p: Double): Double {
        if (sortedNanos.isEmpty()) return 0.0
        val idx = ((sortedNanos.size - 1) * p).toInt()
        return sortedNanos[idx] / 1e6
    }

    private fun keyAtPercentile(totalKeys: Int, n: Int, count: Int): List<String> {

        return (1..count).map { i ->
            "k_%06d".format(totalKeys * i / n)
        }
    }

    private fun appendResults(path: String, results: List<BenchmarkResult>) {
        val file = File(path)
        file.parentFile?.mkdirs()
        val newFile = !file.exists()
        file.appendText(buildString {
            if (newFile) {
                appendLine("part,strategy,workload,keys,threads,ops,opsPerSecond,avgLatencyMs,p50Ms,p95Ms,p99Ms,migrationPct,migrationDurationMs,stddevOverMean,maxOverAvg")
            }
            for (r in results) {
                appendLine(listOf(
                    r.part, r.strategy, r.workload, r.keys, r.threads, r.ops,
                    fmt(r.opsPerSecond), fmt(r.avgLatencyMs),
                    fmt(r.p50Ms), fmt(r.p95Ms), fmt(r.p99Ms),
                    fmt(r.migrationPct), r.migrationDurationMs,
                    fmt(r.stddevOverMean, "%.4f"), fmt(r.maxOverAvg, "%.4f")
                ).joinToString(","))
            }
        })
        println("Saved ${results.size} result(s) to $path")
    }

    private fun defaultCsv(label: String) = "benchmarks/results-$label.csv"

    private fun parseOpts(args: List<String>): Opts {
        var part: String? = null
        var keys: Int? = null
        var threads: Int? = null
        var ops: Int? = null
        var putRatio: Double? = null
        var strategy: StrategyType? = null
        var vnodes: Int? = null
        var csvPath: String? = null
        var extraShard: NodeInfo? = null
        var iterations: Int? = null
        var i = 0
        while (i < args.size) {
            when (args[i]) {
                "--part" -> { part = args[i + 1]; i += 2 }
                "--keys" -> { keys = args[i + 1].toInt(); i += 2 }
                "--threads" -> { threads = args[i + 1].toInt(); i += 2 }
                "--ops" -> { ops = args[i + 1].toInt(); i += 2 }
                "--putRatio" -> { putRatio = args[i + 1].toDouble(); i += 2 }
                "--strategy" -> { strategy = StrategyType.fromCliName(args[i + 1]); i += 2 }
                "--vnodes" -> { vnodes = args[i + 1].toInt(); i += 2 }
                "--csv" -> { csvPath = args[i + 1]; i += 2 }
                "--iterations" -> { iterations = args[i + 1].toInt(); i += 2 }
                "--extra-shard" -> {
                    val parts = args[i + 1].split(":")
                    if (parts.size == 3) {
                        extraShard = NodeInfo(parts[0], parts[1], parts[2].toInt())
                    }
                    i += 2
                }
                else -> i++
            }
        }
        return Opts(part, keys, threads, ops, putRatio, strategy, vnodes, csvPath, extraShard, iterations)
    }

    private data class Opts(
        val part: String?,
        val keys: Int?,
        val threads: Int?,
        val ops: Int?,
        val putRatio: Double?,
        val strategy: StrategyType?,
        val vnodes: Int?,
        val csvPath: String?,
        val extraShard: NodeInfo?,
        val iterations: Int? = null
    )

    private data class BenchmarkResult(
        val part: String,
        val strategy: String,
        val workload: String,
        val keys: Long,
        val threads: Int,
        val ops: Int,
        val opsPerSecond: Double,
        val avgLatencyMs: Double,
        val p50Ms: Double,
        val p95Ms: Double,
        val p99Ms: Double,
        val migrationPct: Double,
        val migrationDurationMs: Long,
        val stddevOverMean: Double,
        val maxOverAvg: Double
    )
}

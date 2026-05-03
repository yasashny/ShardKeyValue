package com.yasashny.shardkv.cli

import com.yasashny.shardkv.common.ClusterInfoPayload
import com.yasashny.shardkv.common.MigrationReport
import com.yasashny.shardkv.common.RingPosition
import com.yasashny.shardkv.common.StatsPayload
import com.yasashny.shardkv.common.StrategyType
import com.yasashny.shardkv.common.fmt

object CliPrinter {
    fun printClusterInfo(info: ClusterInfoPayload) {
        println("Strategy: ${info.strategy}")
        if (info.strategy == StrategyType.CONSISTENT_HASHING) println("Vnodes:   ${info.vnodes}")
        if (info.strategy == StrategyType.RANGE) println("Boundaries: ${info.rangeBoundaries}")
        println("Nodes (${info.nodes.size}):")
        if (info.nodes.isEmpty()) {
            println("  <empty>"); return
        }
        info.nodes.sortedBy { it.nodeId }.forEach { n ->
            val avail = if (info.availability[n.nodeId] == true) "UP  " else "DOWN"
            val w = if (n.weight != 1) " weight=${n.weight}" else ""
            println("  [$avail] ${n.nodeId.padEnd(8)} ${n.host}:${n.port}$w")
        }
    }

    fun printMigrationReport(report: MigrationReport?) {
        if (report == null || report.totalKeys == 0L) return
        println("Migration: moved ${report.movedKeys}/${report.totalKeys} keys (${fmt(report.percentage)}%) in ${report.durationMs}ms")
        if (report.perNodeDelta.isNotEmpty()) {
            println("  per-node delta:")
            report.perNodeDelta.toSortedMap().forEach { (id, d) ->
                val sign = if (d > 0) "+" else ""
                println("    $id: $sign$d")
            }
        }
    }

    fun printStats(stats: StatsPayload) {
        val ratio = if (stats.mean == 0.0) 0.0 else stats.stddev / stats.mean
        println("Total keys: ${stats.totalKeys}")
        println("Mean:       ${fmt(stats.mean)}")
        println("Stddev:     ${fmt(stats.stddev)}")
        println("Stddev/Mean: ${fmt(ratio, "%.4f")}")
        println("Max/Avg:    ${fmt(stats.maxOverAvg, "%.4f")}")
        println("Per-node key count:")
        stats.perNodeKeyCount.toSortedMap().forEach { (id, count) ->
            val pct = if (stats.totalKeys == 0L) 0.0 else count.toDouble() * 100.0 / stats.totalKeys
            println("  ${id.padEnd(8)} ${count.toString().padStart(6)}  (${fmt(pct)}%)")
        }
    }

    fun printRingInfo(positions: List<RingPosition>) {
        if (positions.isEmpty()) { println("(empty ring)"); return }
        println("Ring positions (${positions.size}):")
        positions.forEach { p ->
            println("  token=${p.token.toString().padEnd(22)} node=${p.nodeId.padEnd(8)} vnodeIdx=${p.vnodeIndex}")
        }
    }
}

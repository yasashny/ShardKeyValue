package com.yasashny.shardkv.shard

import java.util.concurrent.ConcurrentHashMap

class KvStore {
    private val map = ConcurrentHashMap<String, String>()

    fun put(key: String, value: String) {
        map[key] = value
    }

    fun get(key: String): String? = map[key]

    fun delete(key: String): Boolean = map.remove(key) != null

    fun keys(): List<String> = map.keys.toList()

    fun snapshot(): Map<String, String> = HashMap(map)

    fun rangeSnapshot(fromInclusive: String, toExclusive: String): Map<String, String> {
        val out = HashMap<String, String>()
        for ((k, v) in map) if (k in fromInclusive..<toExclusive) out[k] = v
        return out
    }

    fun clear() = map.clear()
}

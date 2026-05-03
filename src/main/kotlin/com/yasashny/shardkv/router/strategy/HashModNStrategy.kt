package com.yasashny.shardkv.router.strategy

import com.yasashny.shardkv.common.HashUtil
import com.yasashny.shardkv.common.StrategyType

class HashModNStrategy : OrderedNodeStrategy() {
    override val type: StrategyType = StrategyType.HASH_MOD_N

    override fun route(key: String): String? {
        val n = orderedNodes.size
        if (n == 0) return null
        val h = HashUtil.sha256Long(key)
        val idx = ((h % n) + n) % n
        return orderedNodes[idx.toInt()].nodeId
    }
}

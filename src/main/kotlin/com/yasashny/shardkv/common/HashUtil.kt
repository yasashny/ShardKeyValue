package com.yasashny.shardkv.common

import java.security.MessageDigest

object HashUtil {
    private val digestThreadLocal = ThreadLocal.withInitial { MessageDigest.getInstance("SHA-256") }

    fun sha256Long(input: String): Long {
        val digest = digestThreadLocal.get()
        digest.reset()
        val hash = digest.digest(input.toByteArray(Charsets.UTF_8))
        var result = 0L
        for (i in 0 until 8) {
            result = (result shl 8) or (hash[i].toLong() and 0xFF)
        }
        return result
    }
}

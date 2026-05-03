package com.yasashny.shardkv.common.network

import java.util.concurrent.ConcurrentHashMap

class ConnectionPool {
    private val clients = ConcurrentHashMap<String, TcpClient>()

    fun upsert(nodeId: String, host: String, port: Int): TcpClient {
        val existing = clients[nodeId]
        if (existing != null && existing.host == host && existing.port == port) {
            return existing
        }
        existing?.close()
        val fresh = TcpClient(host, port)
        clients[nodeId] = fresh
        return fresh
    }

    fun remove(nodeId: String) {
        clients.remove(nodeId)?.close()
    }

    fun closeAll() {
        clients.values.forEach { it.close() }
        clients.clear()
    }
}

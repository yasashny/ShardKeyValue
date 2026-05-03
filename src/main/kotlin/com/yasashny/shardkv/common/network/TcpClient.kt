package com.yasashny.shardkv.common.network

import com.yasashny.shardkv.common.Message
import com.yasashny.shardkv.common.toJsonLine
import com.yasashny.shardkv.common.toMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import java.io.BufferedReader
import java.io.InputStreamReader
import java.io.PrintWriter
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

class TcpClient(
    val host: String,
    val port: Int,
    private val connectTimeoutMs: Int = 1500
) {
    private val logger = LoggerFactory.getLogger(TcpClient::class.java)
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val pending = ConcurrentHashMap<String, CompletableDeferred<Message>>()
    private val connected = AtomicBoolean(false)
    private val lock = Any()

    private var socket: Socket? = null
    private var reader: BufferedReader? = null
    private var writer: PrintWriter? = null
    private var readerJob: Job? = null

    fun isConnected(): Boolean = connected.get() && socket?.isClosed == false

    fun connect(): Boolean {
        synchronized(lock) {
            if (isConnected()) return true
            return try {
                val s = Socket()
                s.connect(java.net.InetSocketAddress(host, port), connectTimeoutMs)
                s.keepAlive = true
                socket = s
                reader = BufferedReader(InputStreamReader(s.getInputStream()))
                writer = PrintWriter(s.getOutputStream(), true)
                connected.set(true)
                readerJob = scope.launch { readLoop() }
                logger.debug("Connected to {}:{}", host, port)
                true
            } catch (e: Exception) {
                logger.debug("Failed to connect to {}:{}: {}", host, port, e.message)
                cleanup()
                false
            }
        }
    }

    private suspend fun readLoop() {
        val r = reader ?: return
        try {
            while (isConnected()) {
                val line = withContext(Dispatchers.IO) { r.readLine() } ?: break
                if (line.isBlank()) continue
                try {
                    val msg = line.toMessage()
                    msg.requestId?.let { pending.remove(it)?.complete(msg) }
                } catch (e: Exception) {
                    logger.warn("Failed to parse incoming line from {}:{}: {}", host, port, e.message)
                }
            }
        } catch (_: SocketException) {

        } catch (e: Exception) {
            logger.warn("Read loop error for {}:{}: {}", host, port, e.message)
        } finally {
            connected.set(false)
            failPending()
        }
    }

    private fun failPending() {
        val snapshot = pending.values.toList()
        pending.clear()
        snapshot.forEach { it.cancel() }
    }

    private fun cleanup() {
        try { socket?.close() } catch (_: Exception) {}
        socket = null
        reader = null
        writer = null
        connected.set(false)
    }

    suspend fun request(message: Message, timeoutMs: Long = 3000): Message? {
        val rid = message.requestId
            ?: throw IllegalArgumentException("request requires requestId")
        if (!isConnected() && !connect()) return null
        val deferred = CompletableDeferred<Message>()
        pending[rid] = deferred
        val sent = synchronized(lock) {
            try {
                writer?.print(message.toJsonLine())
                writer?.flush()
                writer != null
            } catch (e: Exception) {
                logger.debug("Send failed to {}:{}: {}", host, port, e.message)
                cleanup()
                false
            }
        }
        if (!sent) {
            pending.remove(rid)
            return null
        }
        return try {
            withTimeout(timeoutMs) { deferred.await() }
        } catch (_: TimeoutCancellationException) {
            pending.remove(rid)
            null
        } catch (_: Exception) {
            pending.remove(rid)
            null
        }
    }

    fun close() {
        synchronized(lock) {
            cleanup()
            scope.cancel()
            failPending()
        }
    }
}

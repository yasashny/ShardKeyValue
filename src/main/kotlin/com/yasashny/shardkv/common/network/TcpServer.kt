package com.yasashny.shardkv.common.network

import com.yasashny.shardkv.common.Message
import com.yasashny.shardkv.common.toJsonLine
import com.yasashny.shardkv.common.toMessage
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.io.BufferedReader
import java.io.InputStreamReader
import java.io.PrintWriter
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException

interface MessageReplier {
    suspend fun reply(message: Message)
}

class TcpServer(
    private val port: Int,
    private val handler: suspend (Message, MessageReplier) -> Unit
) {
    private val logger = LoggerFactory.getLogger(TcpServer::class.java)
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    @Volatile
    private var running = false
    private var serverSocket: ServerSocket? = null

    fun start() {
        running = true
        serverSocket = ServerSocket(port)
        logger.info("TCP server listening on port {}", port)
        scope.launch { acceptLoop() }
    }

    fun stop() {
        running = false
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        scope.cancel()
        logger.info("TCP server on port {} stopped", port)
    }

    private suspend fun acceptLoop() {
        val socket = serverSocket ?: return
        while (running) {
            val client = try {
                withContext(Dispatchers.IO) { socket.accept() }
            } catch (e: SocketException) {
                if (running) logger.warn("Accept failed: {}", e.message)
                return
            } catch (e: Exception) {
                if (running) logger.error("Unexpected accept error", e)
                continue
            }
            scope.launch { handleClient(client) }
        }
    }

    private suspend fun handleClient(socket: Socket) {
        val peer = "${socket.inetAddress.hostAddress}:${socket.port}"
        logger.debug("Accepted connection from {}", peer)
        val writer = PrintWriter(socket.getOutputStream(), true)
        val replier = object : MessageReplier {
            override suspend fun reply(message: Message) {
                withContext(Dispatchers.IO) {
                    synchronized(writer) {
                        writer.print(message.toJsonLine())
                        writer.flush()
                    }
                }
            }
        }
        try {
            BufferedReader(InputStreamReader(socket.getInputStream())).use { reader ->
                while (running && !socket.isClosed) {
                    val line = withContext(Dispatchers.IO) { reader.readLine() } ?: break
                    if (line.isBlank()) continue
                    scope.launch {
                        try {
                            handler(line.toMessage(), replier)
                        } catch (e: Exception) {
                            logger.error("Handler error for line: {}", line, e)
                        }
                    }
                }
            }
        } catch (_: SocketException) {

        } catch (e: Exception) {
            logger.warn("I/O error with {}: {}", peer, e.message)
        } finally {
            try { socket.close() } catch (_: Exception) {}
            logger.debug("Closed connection from {}", peer)
        }
    }
}

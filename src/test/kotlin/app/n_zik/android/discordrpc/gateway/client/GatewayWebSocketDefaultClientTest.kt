package app.n_zik.android.discordrpc.gateway.client

import java.io.Closeable
import java.io.EOFException
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import io.ktor.client.plugins.websocket.webSocketSession
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket

@OptIn(ExperimentalCoroutinesApi::class)
class GatewayWebSocketDefaultClientTest {

    @Test
    fun `default client consumes the real Retry-After once and gates the offline retry`() {
        RetryAfterLoopback().use { server ->
            val scheduler = TestCoroutineScheduler()
            val previousDispatcher = DiscordRpc.backgroundDispatcher
            val previousGate = GatewayWebSocket.offlineGate
            val online = AtomicBoolean(true)
            try {
                DiscordRpc.backgroundDispatcher = StandardTestDispatcher(scheduler)
                GatewayWebSocket.offlineGate = online::get
                val gateway = GatewayWebSocket(
                    token = "fixture",
                    os = "Android",
                    browser = "fixture",
                    device = "fixture",
                    gatewayUrl = server.gatewayUrl,
                )
                try {
                    gateway.connect()
                    awaitAttempts(scheduler, gateway, server, expected = 1)
                    assertEquals(1, server.requests.get())
                    assertEquals(1, server.upgradeHeaders.get())

                    gateway.consumeCapturedUpgradeRefusal()
                    assertNull(gateway.lastUpgradeRefusal, "the first refusal must already have been drained")

                    online.set(false)
                    scheduler.advanceTimeBy(89_999)
                    scheduler.runCurrent()
                    assertEquals(1, gateway.reconnectAttempts, "the server's 90-second delay must be honored")
                    assertEquals(1, server.requests.get())

                    scheduler.advanceTimeBy(1)
                    awaitAttempts(scheduler, gateway, server, expected = 2)
                    assertEquals(1, server.requests.get(), "the offline retry must stop before reaching the server")

                    online.set(true)
                    // The normal second backoff is 2 s with up to 25% jitter.
                    scheduler.advanceTimeBy(2_500)
                    awaitAttempts(scheduler, gateway, server, expected = 3)
                    assertEquals(2, server.requests.get(), "the offline retry must not reuse the previous rate limit")
                    assertEquals(2, server.upgradeHeaders.get())
                    assertFalse(gateway.reconnectAbandoned.value)
                } finally {
                    gateway.close()
                    scheduler.runCurrent()
                }
            } finally {
                GatewayWebSocket.offlineGate = previousGate
                DiscordRpc.backgroundDispatcher = previousDispatcher
            }
        }
    }

    @Test
    fun `offline gate rejects the default client upgrade before refusal capture`() {
        RetryAfterLoopback().use { server ->
            val gateChecks = AtomicInteger()
            val client = GatewayHttpClient.create {
                gateChecks.incrementAndGet()
                false
            }
            try {
                val rejection = assertThrows(Exception::class.java) {
                    // Wait for the real OkHttp interceptor with a wall-clock deadline.
                    runBlocking {
                        withTimeout(5_000) { client.webSocketSession(server.gatewayUrl) }
                    }
                }
                assertFalse(rejection is TimeoutCancellationException, "the offline upgrade must finish")
                assertEquals(1, gateChecks.get())
                assertEquals(0, server.requests.get())
                assertNull(GatewayHttpClient.consumeUpgradeRefusal(client), "the offline refusal must bypass capture")
            } finally {
                client.close()
            }
        }
    }

    private fun awaitAttempts(
        scheduler: TestCoroutineScheduler,
        gateway: GatewayWebSocket,
        server: RetryAfterLoopback,
        expected: Int,
    ) {
        // The socket runs on real OkHttp threads. Pump ready work without advancing retry time.
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (true) {
            server.checkFailure()
            scheduler.runCurrent()
            if (gateway.reconnectAttempts >= expected || System.nanoTime() >= deadline) break
            Thread.sleep(5)
        }
        assertEquals(expected, gateway.reconnectAttempts)
    }

    private class RetryAfterLoopback : Closeable {
        private val listener = ServerSocket(0, 0, InetAddress.getByName("127.0.0.1"))
        private val connection = AtomicReference<Socket?>()
        private val failure = AtomicReference<Exception?>()
        val requests = AtomicInteger()
        val upgradeHeaders = AtomicInteger()
        val gatewayUrl = "ws://127.0.0.1:${listener.localPort}/gateway"

        private val worker = thread(name = "discord-429-loopback", isDaemon = true) {
            try {
                while (!listener.isClosed) {
                    listener.accept().use { socket ->
                        connection.set(socket)
                        try {
                            if (!listener.isClosed) respond(socket)
                        } finally {
                            connection.set(null)
                        }
                    }
                }
            } catch (error: Exception) {
                if (!listener.isClosed) failure.set(error)
            }
        }

        private fun respond(socket: Socket) {
            socket.soTimeout = 5_000
            val reader = socket.getInputStream().bufferedReader(Charsets.US_ASCII)
            val requestLine = reader.readLine() ?: throw EOFException("Missing HTTP request line")
            check(requestLine.startsWith("GET /gateway HTTP/")) { "Unexpected request line: $requestLine" }
            var upgrade = false
            while (true) {
                val header = reader.readLine() ?: throw EOFException("Incomplete HTTP request headers")
                if (header.isEmpty()) break
                if (header.substringBefore(':').equals("Upgrade", ignoreCase = true)) {
                    upgrade = header.substringAfter(':').trim().equals("websocket", ignoreCase = true)
                }
            }
            requests.incrementAndGet()
            if (upgrade) upgradeHeaders.incrementAndGet()

            val response = "HTTP/1.1 429 Too Many Requests\r\n" +
                "Retry-After: 90\r\n" +
                "Content-Length: 0\r\n" +
                "Connection: close\r\n\r\n"
            val output = socket.getOutputStream()
            output.write(response.toByteArray(Charsets.US_ASCII))
            output.flush()
        }

        fun checkFailure() {
            failure.get()?.let { throw AssertionError("Loopback upgrade fixture failed", it) }
        }

        override fun close() {
            listener.close()
            connection.get()?.close()
            worker.join(5_000)
            check(!worker.isAlive) { "Loopback upgrade fixture did not stop" }
            checkFailure()
        }
    }
}

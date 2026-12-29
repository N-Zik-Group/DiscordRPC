package app.n_zik.android.discordrpc.gateway.handshake

import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.entities.activity.Presence
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket

/** Exercises retry, presence and disconnect handling through the Ktor upgrade pipeline. */
class GatewayWebSocketUpgradeTest {

    private companion object {
        // READY arrives as a DISPATCH (op:0) in Discord. An op:11 HEARTBEAT_ACK would
        // be routed to the ack branch, never establishing the session.
        const val READY =
            """{"op":0,"t":"READY","s":1,"d":{"v":9,"session_id":"test-session","resume_gateway_url":"wss://gateway.example/?v=9"}}"""
    }

    @Test
    fun `local and remote close frames keep the first reason and end reception`() = runTest {
        val reason = CloseReason(4000, "Reconnect")
        val local = FakeWebSocketSession()
        local.send(Frame.Close(reason))
        assertTrue(local.outgoing.receive() is Frame.Close)
        assertEquals(reason, local.closeReason.await())
        assertTrue(local.incoming.receiveCatching().isClosed)

        val remote = FakeWebSocketSession()
        remote.feed(Frame.Close(reason))
        remote.feed(Frame.Close(CloseReason(1000, "Late")))
        assertEquals(reason, remote.closeReason.await())
        assertTrue(remote.incoming.receiveCatching().isClosed)
    }

    @Test
    fun `a 429 upgrade refusal waits the imposed delay before the next attempt`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            val engine = ScriptedEngine {
                // Stand in for the production OkHttp interceptor (captures status + Retry-After).
                gateway.lastUpgradeRefusal = GatewayWebSocket.UpgradeRefusal(status = 429, retryAfterSeconds = 90)
                rateLimitResponse(90)
            }
            gateway = newGateway(engine)
            gateway.connect()

            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the first failed attempt must count against the budget")

            testScheduler.advanceTimeBy(89_000)
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the 90s Retry-After must not be cut short")

            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()
            assertEquals(2, gateway.reconnectAttempts, "the second attempt must fire after the full 90s")
            assertFalse(gateway.reconnectAbandoned.value)
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a 429 without a usable Retry-After waits the 60s floor`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            val engine = ScriptedEngine {
                gateway.lastUpgradeRefusal = GatewayWebSocket.UpgradeRefusal(status = 429, retryAfterSeconds = null)
                rateLimitResponse(null)
            }
            gateway = newGateway(engine)
            gateway.connect()

            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts)

            testScheduler.advanceTimeBy(59_000)
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "a header-less 429 must still wait the 60s floor")

            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()
            assertEquals(2, gateway.reconnectAttempts)
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a successful reconnection resets the attempt counter`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            lateinit var session: FakeWebSocketSession
            lateinit var engine: ScriptedEngine
            engine = ScriptedEngine {
                if (engine.upgradeCalls == 1) {
                    gateway.lastUpgradeRefusal = GatewayWebSocket.UpgradeRefusal(status = 429, retryAfterSeconds = null)
                    rateLimitResponse(null)
                } else {
                    session = FakeWebSocketSession()
                    upgradeResponse(session)
                }
            }
            gateway = newGateway(engine)
            gateway.connect()

            // Attempt 1: 429 without header -> 60 s floor.
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts)

            // Attempt 2: 101 + session -> success, counter reset, budget fully restored.
            testScheduler.advanceTimeBy(60_000)
            testScheduler.runCurrent()
            assertEquals(0, gateway.reconnectAttempts, "a successful connection must reset the counter")
            assertFalse(gateway.reconnectAbandoned.value)
            assertEquals(2, engine.upgradeCalls)

            // Drive the handshake to READY: the session is really established end to end.
            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // A presence write now lands on the established session.
            gateway.updatePresence(Presence(activities = emptyList(), since = null, status = "online", afk = false))
            testScheduler.runCurrent()
            assertTrue(framesOfOp(drain(session), 3).isNotEmpty(), "a presence must be written once the session is established")

            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a 4000 close reconnects against the budget and a clean 1000 close stays offline`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            lateinit var currentSession: FakeWebSocketSession
            val engine = ScriptedEngine {
                currentSession = FakeWebSocketSession()
                upgradeResponse(currentSession)
            }
            gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()
            assertEquals(0, gateway.reconnectAttempts)

            // Establish the session.
            currentSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            currentSession.feed(Frame.Text(READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // A 4000 (server-requested reconnect) consumes one attempt and reconnects.
            currentSession.feed(Frame.Close(CloseReason(4000, "Reconnect requested")))
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the immediate 4000 reconnect must count against the budget")

            testScheduler.advanceTimeBy(200)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the 4000 reconnect must open a fresh session")

            // Re-establish the new session, then a clean remote close (1000): offline, no reconnect.
            currentSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            currentSession.feed(Frame.Text(READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            currentSession.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
            assertFalse(gateway.isSessionEstablished())
            // The successful 4000 reconnect already reset the budget to zero; the clean close adds nothing.
            assertEquals(0, gateway.reconnectAttempts, "a clean close must not consume another attempt")

            testScheduler.advanceTimeBy(30_000)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "a clean close must not schedule a reconnection")
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a 4004 close is terminal without consuming the budget or abandoning`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            lateinit var currentSession: FakeWebSocketSession
            val engine = ScriptedEngine {
                currentSession = FakeWebSocketSession()
                upgradeResponse(currentSession)
            }
            gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()

            currentSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            currentSession.feed(Frame.Text(READY))
            testScheduler.runCurrent()

            currentSession.feed(Frame.Close(CloseReason(4004, "Auth failed")))
            testScheduler.runCurrent()

            assertEquals(0, gateway.reconnectAttempts, "a terminal 4004 must not consume the budget")
            assertFalse(gateway.reconnectAbandoned.value, "a terminal 4004 is not an abandonment")
            testScheduler.advanceTimeBy(30_000)
            testScheduler.runCurrent()
            assertEquals(1, engine.upgradeCalls, "a terminal 4004 must not schedule a reconnection")
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `updatePresence aborts early when the gateway is closed while waiting`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            lateinit var currentSession: FakeWebSocketSession
            val engine = ScriptedEngine {
                currentSession = FakeWebSocketSession()
                upgradeResponse(currentSession)
            }
            gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()
            // No READY dispatch: sessionEstablished stays false, updatePresence must wait.

            val job = launch {
                gateway.updatePresence(Presence(activities = emptyList(), since = null, status = "online", afk = false))
            }
            testScheduler.runCurrent()
            assertFalse(job.isCompleted, "updatePresence must wait for the session to be established")

            gateway.close()
            testScheduler.advanceTimeBy(100)
            testScheduler.runCurrent()
            assertTrue(job.isCompleted, "close() must abort the session wait early (no full 30 s)")
            assertEquals(0, gateway.reconnectAttempts, "close() must not schedule anything against the budget")
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `connect after close is ignored and consumes no budget`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            val engine = ScriptedEngine {
                upgradeResponse(FakeWebSocketSession())
            }
            gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()
            assertEquals(1, engine.upgradeCalls)

            gateway.close()
            testScheduler.runCurrent()

            // The lazy reconnect from setActivity() on a closed connection must be a no-op:
            // the client is released, so attempting would burn the budget on a dead client.
            gateway.connect()
            testScheduler.advanceTimeBy(60_000)
            testScheduler.runCurrent()
            assertEquals(1, engine.upgradeCalls, "connect() after close() must not attempt a connection")
            assertEquals(0, gateway.reconnectAttempts, "the budget must not be consumed on a dead client")
            assertFalse(gateway.reconnectAbandoned.value, "no false abandonment on a dead client")
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `updatePresence superseded while waiting for the session is dropped by the production re-check`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            lateinit var currentSession: FakeWebSocketSession
            val engine = ScriptedEngine {
                currentSession = FakeWebSocketSession()
                upgradeResponse(currentSession)
            }
            gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()

            var current = true
            val job = launch {
                gateway.updatePresence(
                    Presence(activities = emptyList(), since = null, status = "online", afk = false),
                    staleCheck = { current },
                )
            }
            testScheduler.runCurrent()
            assertFalse(job.isCompleted, "updatePresence must wait for the session to be established")

            // A newer write supersedes this one while it is still waiting.
            current = false

            // Now establish the session: the wait ends and the production re-check must drop the write.
            currentSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            currentSession.feed(Frame.Text(READY))
            testScheduler.runCurrent()
            // Wake the 10 ms polling step of updatePresence so the post-wait re-check runs.
            testScheduler.advanceTimeBy(20)
            testScheduler.runCurrent()

            assertTrue(job.isCompleted, "updatePresence must return after the post-wait re-check")
            assertTrue(framesOfOp(drain(currentSession), 3).isEmpty(), "a superseded presence must not be written")

            currentSession.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

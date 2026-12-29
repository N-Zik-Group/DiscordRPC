package app.n_zik.android.discordrpc.gateway.session

import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket
import app.n_zik.android.discordrpc.gateway.handshake.FakeWebSocketSession
import app.n_zik.android.discordrpc.gateway.handshake.IMMEDIATE_HELLO
import app.n_zik.android.discordrpc.gateway.handshake.RESUMABLE_READY
import app.n_zik.android.discordrpc.gateway.handshake.ScriptedEngine
import app.n_zik.android.discordrpc.gateway.handshake.drain
import app.n_zik.android.discordrpc.gateway.handshake.framesOfOp
import app.n_zik.android.discordrpc.gateway.handshake.newGateway
import app.n_zik.android.discordrpc.gateway.handshake.rateLimitResponse
import app.n_zik.android.discordrpc.gateway.handshake.upgradeResponse

/** Checks terminal disconnects and the retry floor after refusals. */
class GatewayWebSocketTerminalCloseTest {

    @Test
    fun `a 4004 close sets the terminal code, resets state, and connect starts from a clean slate`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var session: FakeWebSocketSession
            lateinit var freshSession: FakeWebSocketSession
            lateinit var engine: ScriptedEngine
            engine = ScriptedEngine {
                if (engine.upgradeCalls == 1) {
                    session = FakeWebSocketSession()
                } else {
                    freshSession = FakeWebSocketSession()
                }
                upgradeResponse(if (engine.upgradeCalls == 1) session else freshSession)
            }
            val gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()

            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // The server rejects the token.
            session.feed(Frame.Close(CloseReason(4004, "Auth failed")))
            testScheduler.runCurrent()

            assertEquals(4004, gateway.terminalCloseCode.value, "the terminal close code must be surfaced")
            assertEquals(0, gateway.reconnectAttempts, "a terminal 4004 must not consume the budget")
            assertFalse(gateway.reconnectAbandoned.value, "a terminal 4004 is not an abandonment")

            testScheduler.advanceTimeBy(30_000)
            testScheduler.runCurrent()
            assertEquals(1, engine.upgradeCalls, "a terminal 4004 must not schedule a reconnection")

            // A manual connect clears the terminal code and starts a fresh cycle.
            gateway.connect()
            testScheduler.runCurrent()
            assertNull(gateway.terminalCloseCode.value, "connect() must clear the terminal close code")
            assertEquals(2, engine.upgradeCalls, "connect() must open a fresh socket")

            // The 4004 branch reset the session state: the fresh socket identifies instead of
            // resuming the stale session.
            freshSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            val frames = drain(freshSession)
            assertTrue(framesOfOp(frames, 2).isNotEmpty(), "after a 4004 reset the fresh socket must identify")
            assertTrue(framesOfOp(frames, 6).isEmpty(), "after a 4004 reset the fresh socket must not resume the stale session")

            freshSession.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            freshSession.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a chained 429 honors the 60s floor first and the Retry-After second`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var gateway: GatewayWebSocket
            lateinit var session: FakeWebSocketSession
            lateinit var engine: ScriptedEngine
            engine = ScriptedEngine {
                when (engine.upgradeCalls) {
                    1 -> {
                        // Stand in for the production OkHttp interceptor (captures status + Retry-After).
                        gateway.lastUpgradeRefusal = GatewayWebSocket.UpgradeRefusal(status = 429, retryAfterSeconds = null)
                        rateLimitResponse(null)
                    }
                    2 -> {
                        gateway.lastUpgradeRefusal = GatewayWebSocket.UpgradeRefusal(status = 429, retryAfterSeconds = 90)
                        rateLimitResponse(90)
                    }
                    else -> {
                        session = FakeWebSocketSession()
                        upgradeResponse(session)
                    }
                }
            }
            gateway = newGateway(engine)
            gateway.connect()

            // Attempt 1: 429 without header -> 60 s floor.
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the first failed attempt must count against the budget")

            testScheduler.advanceTimeBy(59_000)
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "a header-less 429 must still wait the 60s floor")

            // Attempt 2: 429 with Retry-After: 90 -> waits the full 90 s on top.
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the second attempt must fire after the full 60s floor")
            assertEquals(2, gateway.reconnectAttempts, "the second failed attempt must count against the budget")

            testScheduler.advanceTimeBy(89_000)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the 90s Retry-After must not be cut short")

            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()
            assertEquals(3, engine.upgradeCalls, "the third attempt must fire at t=150s (60s + 90s)")
            assertEquals(0, gateway.reconnectAttempts, "a successful connection must reset the counter")
            assertFalse(gateway.reconnectAbandoned.value)

            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

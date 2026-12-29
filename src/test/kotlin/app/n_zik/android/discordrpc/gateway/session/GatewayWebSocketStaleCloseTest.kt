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
import app.n_zik.android.discordrpc.gateway.handshake.FakeWebSocketSession
import app.n_zik.android.discordrpc.gateway.handshake.IMMEDIATE_HELLO
import app.n_zik.android.discordrpc.gateway.handshake.RESUMABLE_READY
import app.n_zik.android.discordrpc.gateway.handshake.ScriptedEngine
import app.n_zik.android.discordrpc.gateway.handshake.newGateway
import app.n_zik.android.discordrpc.gateway.handshake.upgradeResponse

/** Invalidated sessions must not change the active connection or schedule retries. */
class GatewayWebSocketStaleCloseTest {

    @Test
    fun `a close event from a session invalidated by close is ignored`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var session: FakeWebSocketSession
            val engine = ScriptedEngine {
                session = FakeWebSocketSession()
                upgradeResponse(session)
            }
            val gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()

            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // Invalidate the active generation and release the client.
            gateway.close()
            testScheduler.runCurrent()

            // A 4004 close frame from the dead session lands after the invalidation: it must
            // not surface a terminal error and must not schedule anything.
            session.feed(Frame.Close(CloseReason(4004, "Auth failed")))
            testScheduler.runCurrent()

            assertNull(gateway.terminalCloseCode.value, "a stale close must not set the terminal close code")
            testScheduler.advanceTimeBy(30_000)
            testScheduler.runCurrent()
            assertEquals(1, engine.upgradeCalls, "a stale close must not schedule a reconnection")
            assertFalse(gateway.reconnectAbandoned.value)
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a manual connect during the 4000 parking window supersedes the parked reconnect without a ghost attempt`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var session: FakeWebSocketSession
            val engine = ScriptedEngine {
                session = FakeWebSocketSession()
                upgradeResponse(session)
            }
            val gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()

            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // A 4000 close parks the reconnection in its 200 ms delay.
            session.feed(Frame.Close(CloseReason(4000, "Reconnect requested")))
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the 4000 reconnect must count against the budget")

            // A manual connect() lands in the parking window: it supersedes the parked attempt.
            gateway.connect()
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the manual connect must open a fresh session")
            assertEquals(0, gateway.reconnectAttempts, "connect() resets the budget")

            // The superseded attempt must not schedule a ghost reconnection: its backoff job
            // would cancel the live session's job and cascade into false abandonments.
            testScheduler.advanceTimeBy(30_000)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "a superseded attempt must not schedule a ghost reconnection")
            assertEquals(0, gateway.reconnectAttempts, "a superseded attempt must not consume the budget")
            assertFalse(gateway.reconnectAbandoned.value, "a superseded attempt must not abandon the reconnection")

            // The live session is healthy: it can still establish.
            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished(), "the live session must stay usable after the supersession")

            // A 1 ms interval makes the initial jitter zero under virtual time.
            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

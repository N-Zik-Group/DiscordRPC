package app.n_zik.android.discordrpc.gateway.session

import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.gateway.handshake.FakeWebSocketSession
import app.n_zik.android.discordrpc.gateway.handshake.IMMEDIATE_HELLO
import app.n_zik.android.discordrpc.gateway.handshake.RESUMABLE_READY
import app.n_zik.android.discordrpc.gateway.handshake.ScriptedEngine
import app.n_zik.android.discordrpc.gateway.handshake.drain
import app.n_zik.android.discordrpc.gateway.handshake.framesOfOp
import app.n_zik.android.discordrpc.gateway.handshake.newGateway
import app.n_zik.android.discordrpc.gateway.handshake.upgradeResponse

/** Distinguishes resumable reconnects from fresh identification after invalidation. */
class GatewayWebSocketInvalidSessionTest {

    private companion object {
        const val RESUMED = """{"op":0,"t":"RESUMED","s":1}"""
        const val INVALID_SESSION_NO_RESUME = """{"op":9,"d":false}"""
        const val INVALID_SESSION_RESUMABLE = """{"op":9,"d":true}"""
        const val RECONNECT = """{"op":7}"""
    }

    @Test
    fun `invalid session without resume resets state and re-identifies on the fresh socket`() = runTest {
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

            // The server invalidates the session, non-resumable.
            session.feed(Frame.Text(INVALID_SESSION_NO_RESUME))
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the 4000 reconnect must count against the budget")
            assertEquals(1, engine.upgradeCalls, "the reconnect must wait the standard 200 ms (no legacy long delay)")

            testScheduler.advanceTimeBy(199)
            testScheduler.runCurrent()
            assertEquals(1, engine.upgradeCalls, "the reconnect must still be parked at 199 ms")

            testScheduler.advanceTimeBy(1)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the reconnect must open a fresh socket after the 200 ms")

            // The fresh socket identifies (the reset cleared sessionId), never resumes.
            freshSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            val frames = drain(freshSession)
            assertTrue(framesOfOp(frames, 2).isNotEmpty(), "a non-resumable invalidation must re-identify on the fresh socket")
            assertTrue(framesOfOp(frames, 6).isEmpty(), "a non-resumable invalidation must not resume the dead session")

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
    fun `invalid session with resume keeps state and resumes on the fresh socket`() = runTest {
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

            // The server invalidates the session, but the state is resumable.
            session.feed(Frame.Text(INVALID_SESSION_RESUMABLE))
            testScheduler.runCurrent()
            testScheduler.advanceTimeBy(200)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the reconnect must open a fresh socket after the 200 ms")

            // The fresh socket resumes with the old session id and the kept sequence.
            freshSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            val resume = framesOfOp(drain(freshSession), 6)
            assertEquals(1, resume.size, "a resumable invalidation must resume on the fresh socket")
            val d = requireNotNull(resume.first()["d"]?.jsonObject) { "the RESUME frame must carry a d object" }
            assertEquals("test-session", d["session_id"]?.jsonPrimitive?.content, "the resume must carry the old session id")
            assertEquals(1, d["seq"]?.jsonPrimitive?.intOrNull, "the resume must carry the kept sequence")
            assertEquals("t", d["token"]?.jsonPrimitive?.content)

            freshSession.feed(Frame.Text(RESUMED))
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
    fun `an op 7 reconnect request closes with 4000 and resumes on the fresh socket`() = runTest {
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

            // The server asks for a reconnect (existing fork behavior, unchanged).
            session.feed(Frame.Text(RECONNECT))
            testScheduler.runCurrent()
            assertEquals(1, gateway.reconnectAttempts, "the 4000 reconnect must count against the budget")
            testScheduler.advanceTimeBy(200)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the op 7 reconnect must open a fresh socket")

            // The state was kept, so the fresh socket resumes.
            freshSession.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            val resume = framesOfOp(drain(freshSession), 6)
            assertEquals(1, resume.size, "the op 7 reconnect must resume with the kept session state")
            val d = requireNotNull(resume.first()["d"]?.jsonObject) { "the RESUME frame must carry a d object" }
            assertEquals("test-session", d["session_id"]?.jsonPrimitive?.content)

            freshSession.feed(Frame.Text(RESUMED))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            freshSession.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

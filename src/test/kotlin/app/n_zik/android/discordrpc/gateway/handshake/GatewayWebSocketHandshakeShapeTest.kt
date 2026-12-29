package app.n_zik.android.discordrpc.gateway.handshake

import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.connection.ActivityType
import app.n_zik.android.discordrpc.entities.activity.Activity
import app.n_zik.android.discordrpc.entities.activity.Presence

/** Verifies resume URLs, sequence handling and the wire shape of identify and presence. */
class GatewayWebSocketHandshakeShapeTest {

    private companion object {
        const val GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json"
        const val RESUME_URL = "wss://resume.example/abc"
    }

    @Test
    fun `the first upgrade uses the default gateway url and a reconnection reuses the resume url as-is`() = runTest {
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
            assertEquals(listOf(GATEWAY_URL), engine.upgradeUrls, "the initial upgrade must use the v10 gateway url")

            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()
            session.feed(Frame.Text(RESUMABLE_READY))
            testScheduler.runCurrent()
            assertTrue(gateway.isSessionEstablished())

            // A 4000 close reconnects on the resume URL from READY - as-is, no rewrite.
            session.feed(Frame.Close(CloseReason(4000, "Reconnect requested")))
            testScheduler.runCurrent()
            testScheduler.advanceTimeBy(200)
            testScheduler.runCurrent()
            assertEquals(2, engine.upgradeCalls, "the 4000 reconnect must open a fresh session")
            assertEquals(RESUME_URL, engine.upgradeUrls[1], "the resume url must be used as-is (no rewrite)")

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

    @Test
    fun `the heartbeat sequence is only advanced by non-zero payloads`() = runTest {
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
            // Before any sequence-carrying payload the heartbeat carries d: null - the
            // JsonElement d field is always written, null included.
            val before = framesOfOp(drain(session), 1)
            assertEquals(1, before.size, "exactly the first (one-shot) heartbeat must have been sent")
            assertTrue(before.first()["d"] is JsonNull, "the first heartbeat must carry d: null while sequence == 0")

            // A dispatch with s: 5 advances the sequence: the next heartbeat carries d: 5.
            session.feed(Frame.Text("""{"op":0,"t":"SEQ","s":5}"""))
            testScheduler.runCurrent()
            testScheduler.advanceTimeBy(1)
            testScheduler.runCurrent()
            val afterFive = framesOfOp(drain(session), 1)
            assertEquals(1, afterFive.size)
            assertEquals(5, afterFive.first()["d"]?.jsonPrimitive?.intOrNull, "the heartbeat must carry the advanced sequence")

            // An s: 0 payload must NEVER reset the counter (RESUME would replay seq 0 and
            // the heartbeat would revert to d: null mid-session).
            session.feed(Frame.Text("""{"op":0,"t":"SEQ0","s":0}"""))
            testScheduler.runCurrent()
            testScheduler.advanceTimeBy(1)
            testScheduler.runCurrent()
            val afterZero = framesOfOp(drain(session), 1)
            assertEquals(1, afterZero.size)
            assertEquals(5, afterZero.first()["d"]?.jsonPrimitive?.intOrNull, "an s: 0 payload must not reset the sequence")

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a fresh session sends the first heartbeat immediately without the hello jitter`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var session: FakeWebSocketSession
            // The former initial jitter could delay this frame by 45 seconds.
            val helloLong = """{"op":10,"d":{"heartbeat_interval":45000}}"""
            val engine = ScriptedEngine {
                session = FakeWebSocketSession()
                upgradeResponse(session)
            }
            val gateway = newGateway(engine)
            gateway.connect()
            testScheduler.runCurrent()

            session.feed(Frame.Text(helloLong))
            testScheduler.runCurrent()

            val frames = drain(session)
            assertEquals(1, framesOfOp(frames, 2).size, "the fresh session must identify")
            assertEquals(1, framesOfOp(frames, 1).size, "the first heartbeat must be sent immediately (no HELLO jitter)")

            // The loop keeps the jittered interval (~45 s): nothing further within 1 s.
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()
            assertEquals(0, framesOfOp(drain(session), 1).size, "no loop tick within 1 s of a 45 s interval")

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `the identify payload keeps the fork shape (raw token, capabilities, no intents)`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            lateinit var session: FakeWebSocketSession
            val engine = ScriptedEngine {
                session = FakeWebSocketSession()
                upgradeResponse(session)
            }
            val gateway = newGateway(engine, token = "raw-token")
            gateway.connect()
            testScheduler.runCurrent()

            session.feed(Frame.Text(IMMEDIATE_HELLO))
            testScheduler.runCurrent()

            val identify = framesOfOp(drain(session), 2)
            assertEquals(1, identify.size, "a fresh session must send exactly one IDENTIFY after HELLO")
            val d = requireNotNull(identify.first()["d"]?.jsonObject) { "the IDENTIFY frame must carry a d object" }

            // The fork identifies with a raw token and capabilities, without intents.
            assertEquals("raw-token", d["token"]?.jsonPrimitive?.content, "the token must be sent raw, not Bearer-prefixed")
            assertEquals(16381, d["capabilities"]?.jsonPrimitive?.intOrNull, "capabilities must stay 16381")
            assertEquals("Android", d["properties"]?.jsonObject?.get("os")?.jsonPrimitive?.content)
            assertEquals("b", d["properties"]?.jsonObject?.get("browser")?.jsonPrimitive?.content)
            assertEquals("d", d["properties"]?.jsonObject?.get("device")?.jsonPrimitive?.content)
            assertTrue(d.containsKey("presence"), "the presence block must be present in the fork's IDENTIFY")
            assertEquals("online", d["presence"]?.jsonObject?.get("status")?.jsonPrimitive?.content)
            assertTrue(d.containsKey("client_state"), "the client_state block must be present")
            assertFalse(d.containsKey("intents"), "the fork sends no intents field")

            // The identify was accepted end to end: the session establishes.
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

    @Test
    fun `presence updates encode since as 0 and clearPresence carries the same defaults`() = runTest {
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

            // An op 3 presence update carries status + afk + the activity type code, and
            // encodes since as 0 (never null: explicitNulls would reset Discord's timer).
            gateway.updatePresence(
                Presence(
                    activities = listOf(Activity(name = "Song X", type = ActivityType.PLAYING.value)),
                    since = null,
                    status = "dnd",
                    afk = true,
                ),
            )
            testScheduler.runCurrent()
            val update = framesOfOp(drain(session), 3).last()
            val updateD = requireNotNull(update["d"]?.jsonObject) { "the presence frame must carry a d object" }
            assertEquals(0, updateD["since"]?.jsonPrimitive?.longOrNull, "since must be encoded 0, not null")
            assertEquals("dnd", updateD["status"]?.jsonPrimitive?.content, "the presence status must be carried")
            assertEquals(true, updateD["afk"]?.jsonPrimitive?.booleanOrNull, "the afk flag must be carried")
            val activities = updateD["activities"]?.jsonArray.orEmpty()
            assertEquals(1, activities.size, "the update must carry exactly one activity")
            val activity = activities.first().jsonObject
            assertEquals(0, activity["type"]?.jsonPrimitive?.intOrNull, "the activity type code must be carried")
            assertEquals("Song X", activity["name"]?.jsonPrimitive?.content)

            // clearPresence() sends the same op 3 defaults with an empty activity list.
            gateway.clearPresence()
            testScheduler.runCurrent()
            val clear = framesOfOp(drain(session), 3).last()
            val clearD = requireNotNull(clear["d"]?.jsonObject) { "the clearing frame must carry a d object" }
            assertEquals(0, clearD["since"]?.jsonPrimitive?.longOrNull, "the clearing update must encode since as 0")
            assertEquals("online", clearD["status"]?.jsonPrimitive?.content)
            assertEquals(false, clearD["afk"]?.jsonPrimitive?.booleanOrNull)
            assertTrue(clearD["activities"]?.jsonArray.orEmpty().isEmpty(), "the clearing update must carry no activities")

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

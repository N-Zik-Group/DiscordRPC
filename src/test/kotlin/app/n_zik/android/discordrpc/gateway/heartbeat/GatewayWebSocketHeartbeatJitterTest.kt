package app.n_zik.android.discordrpc.gateway.heartbeat

import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import io.ktor.websocket.readText
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket
import app.n_zik.android.discordrpc.gateway.handshake.FakeWebSocketSession
import app.n_zik.android.discordrpc.gateway.handshake.ScriptedEngine
import app.n_zik.android.discordrpc.gateway.handshake.newGateway
import app.n_zik.android.discordrpc.gateway.handshake.upgradeResponse

/** Checks the jitter bounds and the spacing of successive heartbeat ticks. */
class GatewayWebSocketHeartbeatJitterTest {

    private companion object {
        // 200 ms keeps the loop under the 10 s watchdog threshold while making the
        // ±5 % bound (190..210) observable.
        const val HELLO = """{"op":10,"d":{"heartbeat_interval":200}}"""
    }

    @Test
    fun `applyHeartbeatJitter stays within plus-or-minus five percent of the interval`() {
        val gateway = GatewayWebSocket("t", "Android", "b", "d")
        try {
            repeat(200) {
                val jittered = gateway.applyHeartbeatJitter(45_000)
                assertTrue(
                    jittered in 42_750..47_250,
                    "jittered interval $jittered must stay within ±5% of 45000ms",
                )
            }
            // Small intervals: the ±5% delta floors at 0, so the interval is unchanged.
            assertEquals(0L, gateway.applyHeartbeatJitter(0))
            assertEquals(1L, gateway.applyHeartbeatJitter(1))
            assertEquals(10L, gateway.applyHeartbeatJitter(10))
        } finally {
            gateway.close()
        }
    }

    @Test
    fun `the heartbeat loop reuses one stable jittered interval for the whole session`() = runTest {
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

            session.feed(Frame.Text(HELLO))
            testScheduler.runCurrent()

            // The one-shot frame is drained one tick late. Compare only the periodic ticks.
            val ticks = mutableListOf<Long>()
            while (ticks.size < 4) {
                testScheduler.advanceTimeBy(1)
                testScheduler.runCurrent()
                while (true) {
                    val result = session.outgoing.tryReceive()
                    if (!result.isSuccess) break
                    val frame = result.getOrNull()
                    if (frame is Frame.Text && frame.readText().contains("\"op\":1")) {
                        ticks.add(testScheduler.currentTime)
                    }
                }
            }

            val delta1 = ticks[2] - ticks[1]
            val delta2 = ticks[3] - ticks[2]
            assertEquals(delta1, delta2, "the jittered interval must be constant for the whole session (computed once at loop start)")
            assertTrue(delta1 in 190..210, "the interval must stay within ±5% of 200ms (was $delta1)")

            // Tear the session down before the test ends (live heartbeat loop OOM hazard).
            session.feed(Frame.Close(CloseReason(1000, "Bye")))
            testScheduler.runCurrent()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

package app.n_zik.android.discordrpc.connection

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket
import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.artwork.ArtworkCache
import app.n_zik.android.discordrpc.entities.activity.Presence

/** Verifies that newer presence and clear operations win across gateway suspension. */
class DiscordRpcConnectionStaleGuardTest {

    // Suspend one gateway write while a newer request can proceed.
    private class RecordingGateway : GatewayWebSocket("t", "Android", "b", "d") {
        val presences = mutableListOf<Presence>()
        var clearCount = 0
        var gate: CompletableDeferred<Unit>? = null

        override fun isSessionEstablished(): Boolean = true

        override suspend fun updatePresence(presence: Presence, staleCheck: (() -> Boolean)?) {
            gate?.await()
            if (staleCheck != null && !staleCheck()) return
            presences.add(presence)
        }

        override suspend fun clearPresence() {
            clearCount++
        }
    }

    private fun connectionWith(fake: RecordingGateway): DiscordRpcConnection =
        DiscordRpcConnection("t", gatewayFactory = { _, _, _, _ -> fake })

    @Test
    fun `clearActivity supersedes an in-flight setActivity`() = runTest {
        val fake = RecordingGateway()
        val connection = connectionWith(fake)
        val gate = CompletableDeferred<Unit>()
        fake.gate = gate

        launch {
            connection.setActivity(name = "Song A")
        }
        testScheduler.runCurrent() // A reaches the gate, mid-flight

        connection.clearActivity()
        gate.complete(Unit)
        testScheduler.runCurrent()

        assertTrue(fake.presences.isEmpty(), "the superseded setActivity must not reach the gateway")
        assertEquals(1, fake.clearCount)
        connection.closeDirect()
    }

    @Test
    fun `a newer setActivity supersedes an in-flight one`() = runTest {
        val fake = RecordingGateway()
        val connection = connectionWith(fake)
        val gate = CompletableDeferred<Unit>()
        fake.gate = gate

        launch {
            connection.setActivity(name = "Song A")
        }
        testScheduler.runCurrent() // A reaches the gate, mid-flight

        launch {
            connection.setActivity(name = "Song B")
        }
        testScheduler.advanceTimeBy(500)
        testScheduler.runCurrent() // B reaches the gate after bumping the activity id

        gate.complete(Unit)
        testScheduler.runCurrent()

        assertEquals(1, fake.presences.size, "only the most recent setActivity may be written")
        assertEquals("Song B", fake.presences.first().activities.first().name)
        connection.closeDirect()
    }

    @Test
    fun `setActivity writes a single presence on an established session`() = runTest {
        val fake = RecordingGateway()
        val connection = connectionWith(fake)

        connection.setActivity(name = "Song C")

        assertEquals(1, fake.presences.size)
        assertEquals("Song C", fake.presences.first().activities.first().name)
        connection.closeDirect()
    }

    @Test
    fun `clearing or replacing a repeated image cancels both the owner and the waiting refresh`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            for (end in listOf("clear", "replace", "account")) {
                ArtworkCache.clear()
                val fake = RecordingGateway()
                val gate = CompletableDeferred<String>()
                val requests = mutableListOf<String>()
                val large = "https://example.invalid/large"
                val small = "https://example.invalid/small"
                var finished = false
                val connection = DiscordRpcConnection(
                    "t",
                    gatewayFactory = { _, _, _, _ -> fake },
                    externalAssetFetcher = { url ->
                        requests.add(url)
                        try {
                            gate.await()
                        } finally {
                            finished = true
                        }
                    },
                )
                try {
                    repeat(2) { connection.setActivity(name = "Song", largeImage = large, smallImage = small) }
                    testScheduler.runCurrent()
                    assertEquals(listOf(large), requests, end)
                    assertTrue(!finished, end)
                    when (end) {
                        "clear" -> connection.clearActivity()
                        "replace" -> connection.setActivity(name = "Next", largeImage = "next")
                        "account" -> connection.clearArtworkCache()
                    }
                    testScheduler.runCurrent()
                    assertTrue(finished, "The original upload must be cancelled on $end")
                    gate.complete("mp:obsolete")
                    testScheduler.runCurrent()
                    assertEquals(listOf(large), requests, end)
                    assertEquals(0, ArtworkCache.size, end)
                    assertTrue(fake.presences.none { it.activities.single().assets?.largeImage == "mp:obsolete" })
                    if (end == "replace") assertEquals("mp:next", fake.presences.last().activities.single().assets?.largeImage)
                } finally {
                    connection.closeDirect()
                    ArtworkCache.clear()
                }
            }
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `resuming a stale first send does not cancel the new upload or overwrite its pairing`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        ArtworkCache.clear()
        val fake = RecordingGateway()
        val firstSend = CompletableDeferred<Unit>()
        val upload = CompletableDeferred<String>()
        val requests = mutableListOf<String>()
        val connection = DiscordRpcConnection(
            "t",
            gatewayFactory = { _, _, _, _ -> fake },
            externalAssetFetcher = { url ->
                requests.add(url)
                upload.await()
            },
        )
        try {
            fake.gate = firstSend
            launch { connection.setActivity(name = "Old", largeImage = "https://example.invalid/old") }
            testScheduler.runCurrent()
            fake.gate = null
            val latest = "https://example.invalid/latest"
            connection.setActivity(name = "Latest", largeImage = latest)
            testScheduler.runCurrent()
            firstSend.complete(Unit)
            testScheduler.runCurrent()
            assertEquals(listOf(latest), requests)
            upload.complete("mp:new")
            testScheduler.runCurrent()
            connection.setActivity(name = "Refresh", largeImage = latest)
            testScheduler.runCurrent()
            val activities = fake.presences.map { it.activities.single() }
            assertEquals(listOf("Latest", "Latest", "Refresh"), activities.map { it.name })
            assertEquals(listOf(null, "mp:new", "mp:new"), activities.map { it.assets?.largeImage })
        } finally {
            connection.closeDirect()
            ArtworkCache.clear()
            DiscordRpc.backgroundDispatcher = previous
        }
    }
}

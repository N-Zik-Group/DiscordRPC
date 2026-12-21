package com.metrolist.music.discordrpc.connection

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import com.metrolist.music.discordrpc.DiscordRpc
import com.metrolist.music.discordrpc.artwork.ArtworkCache
import com.metrolist.music.discordrpc.artwork.activityOf
import com.metrolist.music.discordrpc.artwork.clearRememberedArtwork
import com.metrolist.music.discordrpc.artwork.connectionWith
import com.metrolist.music.discordrpc.artwork.differentImageSupersede
import com.metrolist.music.discordrpc.artwork.failedDifferentImage
import com.metrolist.music.discordrpc.artwork.failedUploadRetry
import com.metrolist.music.discordrpc.artwork.sameImageRepeat
import com.metrolist.music.discordrpc.artwork.sameImageSupersede
import com.metrolist.music.discordrpc.artwork.stableLargeAndSmall

/**
 * Two-phase presence tests (item 4): setActivity sends the text-only presence IMMEDIATELY
 * and resolves the images in a cancellable job, re-sending with the resolved assets only if
 * the write still won the race. The upload is cancelled by a newer setActivity with
 * DIFFERENT (or no) images, by clearActivity and by close/closeDirect — a newer setActivity
 * with the SAME images (the app's refresh tick) keeps the in-flight upload running — and a
 * cancelled upload never writes to the cache. Once an image has resolved, same-image ticks
 * reuse the remembered asset and send the complete presence in a single send.
 */
class DiscordRpcConnectionTwoPhaseTest {


    @Test
    fun `setActivity without images sends exactly one text-only presence`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            val connection = connectionWith(fake)

            connection.setActivity(name = "Song X")
            testScheduler.runCurrent()

            assertEquals(1, fake.presences.size, "a no-image setActivity must produce exactly one send")
            assertNull(activityOf(0, fake.presences).assets, "the single send must be text-only (no assets block)")
            assertEquals("Song X", activityOf(0, fake.presences).name)
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    /**
     * An mp: image needs no network round-trip, but the two-phase contract still applies:
     * the text-only presence lands immediately and the (instant) resolution re-sends with
     * the asset — the mp: path shares the same code path as the upload path.
     */
    @Test
    fun `an mp image sends twice — text only first, then with the asset`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            val connection = connectionWith(fake)

            connection.setActivity(name = "Song A", largeImage = "mp:art-123", largeText = "Cover")
            testScheduler.runCurrent()

            assertEquals(2, fake.presences.size, "the two-phase send must produce text-only then asset sends")
            assertNull(activityOf(0, fake.presences).assets, "the first send must be text-only")
            val assets = activityOf(1, fake.presences).assets
            assertNotNull(assets, "the second send must carry the asset")
            assertEquals("mp:art-123", assets?.largeImage, "an mp: image must be kept as-is (no upload)")
            assertEquals("Cover", assets?.largeText)
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `an http image resolves through the external asset fetcher and re-sends with the uploaded asset`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            val connection = connectionWith(fake) { "mp:uploaded-1" }

            connection.setActivity(name = "Song A", largeImage = "http://img.example/c.png", largeText = "Cover")
            testScheduler.runCurrent()

            assertEquals(2, fake.presences.size)
            assertNull(activityOf(0, fake.presences).assets, "the first send must be text-only")
            val assets = activityOf(1, fake.presences).assets
            assertNotNull(assets, "the second send must carry the resolved assets")
            assertEquals("mp:uploaded-1", assets?.largeImage, "the http image must be replaced by the uploaded mp: asset")
            assertEquals(1, ArtworkCache.size, "the resolution must be cached")
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    /**
     * Failed-upload regression: a failed upload must NOT fall back to the raw URL (Discord
     * cannot render it) and must NOT be cached (a cached raw URL would poison the
     * resolution for this artwork forever — the image stays dead until a token change).
     * The phase-1 text-only presence stays; the next update (the app's 5 s tick) retries
     * the upload on a cache miss and the presence then carries the image.
     */
    @Test
    fun `a failed upload is not cached and the next update retries it`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            var attempts = 0
            // The first upload fails (429 / network hiccup), the retry succeeds.
            val connection = connectionWith(fake) {
                attempts++
                if (attempts == 1) null else "mp:ok"
            }

            connection.setActivity(name = "Song A", largeImage = "http://img.example/a.png")
            testScheduler.runCurrent()
            assertEquals(1, fake.presences.size, "the failed upload must leave only the phase-1 text-only presence")
            assertNull(activityOf(0, fake.presences).assets, "no raw URL may be sent as an asset on failure")
            assertEquals(0, ArtworkCache.size, "a failed upload must NOT be cached (no raw-URL poisoning)")

            // The next update (the app's 5 s refresh tick on the same artwork) must RETRY
            // the upload — a cache miss.
            connection.setActivity(name = "Song A", largeImage = "http://img.example/a.png", details = "t5")
            testScheduler.advanceTimeBy(500) // setActivity's 500 ms limit (virtual time)
            testScheduler.runCurrent()
            assertEquals(2, attempts, "the failed upload must be retried on the next update")
            assertEquals(1, ArtworkCache.size, "the retry's successful upload must be cached")
            assertTrue(
                fake.presences.any { it.activities.any { a -> a.assets?.largeImage == "mp:ok" } },
                "the presence must carry the image once the upload succeeds",
            )
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a newer setActivity cancels the in-flight image resolution`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            val fetchGate = CompletableDeferred<Unit>()
            // The upload never completes on its own: it must be cancelled by the supersede.
            val connection = connectionWith(fake) { fetchGate.await(); "mp:never" }

            connection.setActivity(name = "Song A", largeImage = "http://img.example/a.png")
            testScheduler.runCurrent()
            assertEquals(1, fake.presences.size, "the text-only first send must land immediately")
            assertNull(activityOf(0, fake.presences).assets)

            // A newer activity supersedes the in-flight upload (even without images: the
            // cancel precedes the no-image early return, upstream RM L361 parity).
            connection.setActivity(name = "Song B")
            testScheduler.advanceTimeBy(500) // setActivity's 500 ms debounce (virtual time)
            testScheduler.runCurrent()

            assertEquals(2, fake.presences.size, "the superseding setActivity must send its own text-only presence")
            assertEquals("Song B", activityOf(1, fake.presences).name)
            assertFalse(
                fake.presences.any { it.activities.any { a -> a.assets != null } },
                "the superseded upload must never re-send a stale activity",
            )

            // Release the parked fetcher: the cancelled job must not write to the cache.
            fetchGate.complete(Unit)
            testScheduler.runCurrent()
            assertEquals(0, ArtworkCache.size, "a cancelled upload must not leave a cache entry")
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `closeDirect cancels the in-flight image resolution without a cache write`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            val fetchGate = CompletableDeferred<Unit>()
            val connection = connectionWith(fake) { fetchGate.await(); "mp:never" }

            connection.setActivity(name = "Song A", largeImage = "http://img.example/a.png")
            testScheduler.runCurrent()
            assertEquals(1, fake.presences.size, "the text-only first send must land immediately")

            // The connection goes away mid-upload (idle timeout, token change, …).
            connection.closeDirect()
            testScheduler.runCurrent()

            fetchGate.complete(Unit)
            testScheduler.runCurrent()

            assertEquals(1, fake.presences.size, "the cancelled upload must not re-send the activity")
            assertEquals(0, ArtworkCache.size, "a cancelled upload must not leave a cache entry")
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `clearActivity wins over an in-flight image resolution`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            val fetchGate = CompletableDeferred<Unit>()
            val connection = connectionWith(fake) { fetchGate.await(); "mp:never" }

            connection.setActivity(name = "Song A", largeImage = "http://img.example/a.png")
            testScheduler.runCurrent()
            assertEquals(1, fake.presences.size, "the text-only first send must land immediately")

            // The user clears the activity while the upload is in flight (browsing toggle).
            connection.clearActivity()
            testScheduler.runCurrent()

            fetchGate.complete(Unit)
            testScheduler.runCurrent()

            assertEquals(1, fake.presences.size, "the cleared activity must not be resurrected by its upload")
            assertEquals(1, fake.clearCount, "the clear must reach the gateway")
            assertEquals(0, ArtworkCache.size, "a cancelled upload must not leave a cache entry")
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    @Test
    fun `a superseded phase-2 send is dropped by the activity id re-check`() = runTest {
        val previous = DiscordRpc.backgroundDispatcher
        DiscordRpc.backgroundDispatcher = UnconfinedTestDispatcher(testScheduler)
        try {
            ArtworkCache.clear()
            val fake = RecordingGateway()
            // The upload resolves immediately; the gate parks the SECOND presence write
            // itself (inside updatePresence) so a newer activity can supersede mid-write.
            fake.gates += null
            val gate = CompletableDeferred<Unit>()
            fake.gates += gate
            val connection = connectionWith(fake) { "mp:up" }

            connection.setActivity(name = "Song A", largeImage = "http://img.example/a.png")
            testScheduler.runCurrent()
            assertEquals(1, fake.presences.size, "the text-only first send must land immediately")

            // Start the newer activity in its own coroutine: its activity id is bumped at
            // entry (before the debounce delay parks it), so by the time the parked second
            //
            // write resumes it is already superseded. (The test dispatcher resumes eagerly,
            // so the gate must be released only AFTER the id bump.)
            val newer = launch { connection.setActivity(name = "Song B") }
            testScheduler.runCurrent()

            // Release the parked second write: the activity id re-check must drop it.
            gate.complete(Unit)
            testScheduler.runCurrent()

            // The newer activity still sends its own presence after its debounce.
            testScheduler.advanceTimeBy(500)
            testScheduler.runCurrent()
            assertTrue(newer.isCompleted, "the newer activity must have sent its presence")

            assertEquals(2, fake.presences.size, "the superseded second send must be dropped by the activity id re-check")
            assertEquals("Song B", activityOf(1, fake.presences).name)
            assertFalse(
                fake.presences.any { it.activities.any { a -> a.assets != null } },
                "the dropped send must not carry the resolved asset",
            )
            connection.closeDirect()
        } finally {
            DiscordRpc.backgroundDispatcher = previous
        }
    }

    /**
     * PW-7 regression: the app re-sends the SAME artwork every refresh tick (5 s) to move
     * the timestamps. A same-image supersede must NOT cancel the in-flight upload — an
     * unconditional cancel killed a slow first upload on every tick, so the presence stayed
     * image-less indefinitely while playback was stable. The activityId guard still drops
     * the first tick's stale second send; the finished upload lands in the cache and the
     * current tick re-sends phase 2 with the image.
     */
    @Test
    fun `a same-image supersede keeps the in-flight upload running and the image appears on the next tick`() =
        sameImageSupersede()

    @Test
    fun `a repeated same-image setActivity reuses the uploaded asset and sends once`() = sameImageRepeat()

    @Test
    fun `after a failed upload the next same-image tick retries and later ticks reuse the asset`() = failedUploadRetry()

    @Test
    fun `a different-image supersede still cancels the in-flight upload`() = differentImageSupersede()

    @Test
    fun `a remembered asset is never sent for a different image, even if the new upload fails`() = failedDifferentImage()

    @Test
    fun `a stable large+small tick reuses both assets and a song switch keeps the small asset`() = stableLargeAndSmall()

    @Test
    fun `clearArtworkCache resets the remembered assets so the next tick re-uploads`() = clearRememberedArtwork()
}

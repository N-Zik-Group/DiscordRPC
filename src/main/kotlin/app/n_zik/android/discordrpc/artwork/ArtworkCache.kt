package app.n_zik.android.discordrpc.artwork

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive

internal object ArtworkCache {

    /**
     * Hard cap on the cached image resolutions (upstream parity:
     * DiscordExternalAssets.CACHE_MAX_SIZE = 128). [trimCache] evicts on insert, so the
     * cache never grows past the cap.
     */
    private const val MAX_ENTRIES = 128

    private val lock = Any()
    private val cache = mutableMapOf<String, String>()

    /**
     * In-flight fetch per key: concurrent [getOrFetch] calls for the same image share ONE
     * fetch instead of each uploading the same artwork (concurrent duplicate uploads hit
     * Discord's external-assets rate limit — the app's 5 s refresh tick and the advanced
     * settings re-sync can both resolve the same URL at once). The owner publishes the
     * outcome to the joiners and releases the slot on completion, cancellation or failure.
     */
    private val inFlight = mutableMapOf<String, CompletableDeferred<String?>>()

    /** Number of cached entries (test support — the cap is otherwise unobservable). */
    internal val size: Int get() = synchronized(lock) { cache.size }

    /**
     * Returns the cached resolution for [key], or runs [fetch] once and caches a non-null
     * result. A null result (failed upload) is NEVER cached, so the next call retries the
     * fetch. Concurrent callers for the same key join the single in-flight fetch instead
     * of duplicating it.
     */
    suspend fun getOrFetch(key: String, fetch: suspend () -> String?): String? {
        currentCoroutineContext().ensureActive()
        val deferred = CompletableDeferred<String?>()
        val pending = synchronized(lock) {
            cache[key]?.let { return it }
            inFlight.putIfAbsent(key, deferred)
        }
        if (pending != null) return pending.await()

        try {
            val result = fetch()
            currentCoroutineContext().ensureActive()
            synchronized(lock) {
                if (inFlight[key] !== deferred) throw CancellationException("Artwork cache cleared")
                if (result != null) {
                    cache[key] = result
                    trimCache()
                }
            }
            deferred.complete(result)
            return result
        } catch (error: Throwable) {
            // Propagate the same failure to every waiter, including cancellation.
            deferred.completeExceptionally(error)
            throw error
        } finally {
            synchronized(lock) { inFlight.remove(key, deferred) }
        }
    }

    private fun trimCache() {
        if (cache.size > MAX_ENTRIES) cache.remove(cache.keys.first())
    }

    /**
     * Empties the cache. Fork addition (item 10): the app calls this on token change, so
     * a new account never inherits the previous account's uploaded asset mappings
     * (upstream never calls clearCache() in production).
     */
    fun clear() {
        val pending = synchronized(lock) {
            cache.clear()
            inFlight.values.toList().also { inFlight.clear() }
        }
        pending.forEach { it.cancel() }
    }
}

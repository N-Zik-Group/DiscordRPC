package app.n_zik.android.discordrpc.connection

import java.util.concurrent.atomic.AtomicLong
import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.statement.bodyAsText
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelChildren
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import org.json.JSONObject
import timber.log.Timber
import app.n_zik.android.discordrpc.artwork.ArtworkCache
import app.n_zik.android.discordrpc.entities.activity.Activity
import app.n_zik.android.discordrpc.entities.activity.Assets
import app.n_zik.android.discordrpc.entities.activity.Button
import app.n_zik.android.discordrpc.entities.activity.Metadata
import app.n_zik.android.discordrpc.entities.activity.Presence
import app.n_zik.android.discordrpc.entities.activity.Timestamps

import app.n_zik.android.discordrpc.DiscordRpc
import app.n_zik.android.discordrpc.account.UserInfo
import app.n_zik.android.discordrpc.artwork.fetchExternalAsset
import app.n_zik.android.discordrpc.artwork.resolveArtworkAsset
import app.n_zik.android.discordrpc.client.SuperProperties
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket

enum class ActivityType(val value: Int) {
    PLAYING(0),
    STREAMING(1),
    LISTENING(2),
    WATCHING(3),
    COMPETING(5),
}

class DiscordRpcConnection(
    private val token: String,
    os: String = "Android",
    browser: String = "Discord Android",
    device: String = "Generic Android Device",
    private val userAgent: String = "Discord-Android/314013;RNA",
    private val superPropertiesBase64: String? = null,
    private val gatewayFactory: (String, String, String, String) -> GatewayWebSocket = { t, o, b, d ->
        GatewayWebSocket(t, o, b, d)
    },
    // Tests replace the external upload without creating a network request.
    private val externalAssetFetcher: (suspend (String) -> String?)? = null,
) {
    private val tag = "DiscordRpc"
    private val gateway = gatewayFactory(token, os, browser, device)
    private val httpClient = HttpClient()
    private val artworkScope = CoroutineScope(SupervisorJob() + DiscordRpc.backgroundDispatcher + httpScopeExceptionHandler)
    private var lastUpdateTime = 0L
    private val minUpdateInterval = 500L

    // Reject stale sends after a song change, session wait or clear.
    private val activityId = AtomicLong(0)

    private var lastLargeImage: String? = null
    private var lastSmallImage: String? = null

    // Read or invalidate the raw image and its resolved asset as one pair.
    private val assetLock = Any()

    // A missing asset remains eligible for a retry.
    private var lastLargeAsset: String? = null
    private var lastSmallAsset: String? = null

    /** True once the underlying gateway gave up retrying (see GatewayWebSocket.MAX_RECONNECT_ATTEMPTS). */
    val reconnectAbandoned: StateFlow<Boolean>
        get() = gateway.reconnectAbandoned

    /** Reports a terminal gateway close code when reconnecting would fail. */
    val terminalCloseCode: StateFlow<Int?>
        get() = gateway.terminalCloseCode

    /** Drops uploaded assets when switching accounts. */
    fun clearArtworkCache() {
        invalidateArtwork(clearCache = true)
    }

    /** Whether the gateway has an established session. */
    fun isRunning(): Boolean = gateway.isSessionEstablished()

    /** Starts the gateway connection. */
    fun connect() {
        Timber.tag(tag).i("connect() called")
        gateway.connect()
    }

    /** Sends presence first and adds newly resolved artwork only while this update is current. */
    suspend fun setActivity(
        name: String?,
        type: ActivityType = ActivityType.LISTENING,
        state: String? = null,
        details: String? = null,
        timestamps: Timestamps? = null,
        largeImage: String? = null,
        largeText: String? = null,
        smallImage: String? = null,
        smallText: String? = null,
        buttons: List<Button>? = null,
        status: String = "online",
        since: Long? = null,
        applicationId: String? = null,
    ) {
        val expectedActivityId = synchronized(assetLock) { activityId.incrementAndGet() }
        awaitUpdateWindow()
        if (!isRunning()) gateway.connect()

        suspend fun publish(large: String?, small: String?) = sendPresence(
            name = name,
            type = type,
            state = state,
            details = details,
            timestamps = timestamps,
            resolvedLargeImage = large,
            largeText = largeText,
            resolvedSmallImage = small,
            smallText = smallText,
            buttons = buttons,
            status = status,
            since = since,
            applicationId = applicationId,
            expectedActivityId = expectedActivityId,
        )

        val reuse = reusableArtwork(largeImage, smallImage)
        publish(reuse.largeAsset, reuse.smallAsset)
        trackArtwork(expectedActivityId, largeImage, smallImage, reuse) {
            val large = largeImage?.let { resolveImage(it) }
            val small = smallImage?.let { resolveImage(it) }
            if (!rememberResolved(expectedActivityId, large, small)) return@trackArtwork
            if (large == null && small == null) {
                Timber.tag(tag).w("Image upload failed, keeping text-only presence until the next update")
                return@trackArtwork
            }
            publish(large, small)
        }
    }

    private suspend fun awaitUpdateWindow() {
        val elapsed = System.currentTimeMillis() - lastUpdateTime
        if (elapsed < minUpdateInterval) delay(minUpdateInterval - elapsed)
        lastUpdateTime = System.currentTimeMillis()
    }

    private data class ArtworkReuse(
        val sameLarge: Boolean,
        val sameSmall: Boolean,
        val largeAsset: String?,
        val smallAsset: String?,
    ) {
        fun needsResolution(large: String?, small: String?): Boolean =
            (!large.isNullOrBlank() && largeAsset == null) || (!small.isNullOrBlank() && smallAsset == null)
    }

    private fun reusableArtwork(large: String?, small: String?): ArtworkReuse = synchronized(assetLock) {
        val sameLarge = large == lastLargeImage
        val sameSmall = small == lastSmallImage
        ArtworkReuse(
            sameLarge,
            sameSmall,
            if (sameLarge) lastLargeAsset else null,
            if (sameSmall) lastSmallAsset else null,
        )
    }

    private fun trackArtwork(
        expectedId: Long,
        large: String?,
        small: String?,
        reuse: ArtworkReuse,
        resolve: suspend () -> Unit,
    ) {
        val next = synchronized(assetLock) {
            // The first publish may have waited while a newer song installed its own job.
            if (expectedId != activityId.get()) return
            // A refresh can be waiting on an earlier upload. Cancel both when the artwork changes.
            if (!reuse.sameLarge || !reuse.sameSmall) artworkScope.coroutineContext.cancelChildren()
            lastLargeImage = large
            lastSmallImage = small
            if (!reuse.sameLarge) lastLargeAsset = null
            if (!reuse.sameSmall) lastSmallAsset = null
            if (!reuse.needsResolution(large, small)) return
            artworkScope.launch(start = CoroutineStart.LAZY) { resolve() }
        }
        next.start()
    }

    private fun invalidateArtwork(clearCache: Boolean = false) {
        synchronized(assetLock) {
            activityId.incrementAndGet()
            artworkScope.coroutineContext.cancelChildren()
            if (clearCache) {
                ArtworkCache.clear()
                lastLargeAsset = null
                lastSmallAsset = null
            }
        }
    }

    private fun rememberResolved(expectedId: Long, large: String?, small: String?): Boolean {
        if (expectedId != activityId.get()) return false
        synchronized(assetLock) {
            // A song skip while acquiring the lock must not pair old assets with new images.
            if (expectedId != activityId.get()) return false
            if (large != null) lastLargeAsset = large
            if (small != null) lastSmallAsset = small
        }
        return true
    }

    private suspend fun sendPresence(
        name: String?,
        type: ActivityType,
        state: String?,
        details: String?,
        timestamps: Timestamps?,
        resolvedLargeImage: String?,
        largeText: String?,
        resolvedSmallImage: String?,
        smallText: String?,
        buttons: List<Button>?,
        status: String,
        since: Long?,
        applicationId: String?,
        expectedActivityId: Long,
    ) {
        val buttonLabels = buttons?.map { it.label }?.takeIf { it.isNotEmpty() }
        val buttonUrls = buttons?.map { it.url }?.takeIf { it.isNotEmpty() }

        Timber.tag(tag).d("Sending presence update to gateway (assets=${resolvedLargeImage != null || resolvedSmallImage != null})")
        gateway.updatePresence(
            Presence(
                activities = listOf(
                    Activity(
                        name = name ?: "Metrolist",
                        type = type.value,
                        applicationId = applicationId,
                        state = state,
                        details = details,
                        timestamps = timestamps,
                        assets = if (resolvedLargeImage != null || resolvedSmallImage != null) {
                            Assets(
                                largeImage = resolvedLargeImage,
                                largeText = largeText,
                                smallImage = resolvedSmallImage,
                                smallText = smallText,
                            )
                        } else null,
                        buttons = buttonLabels,
                        metadata = buttonUrls?.let { Metadata(buttonUrls = it) },
                    ),
                ),
                since = since,
                status = status,
                afk = false,
            ),
            staleCheck = { expectedActivityId == activityId.get() },
        )
    }

    /** Invalidates uploads before clearing the current presence. */
    suspend fun clearActivity(status: String = "online") {
        invalidateArtwork()
        if (isRunning()) {
            Timber.tag(tag).i("Clearing activity")
            gateway.clearPresence()
        }
    }

    /** Clears presence and releases gateway and HTTP resources. */
    suspend fun close() {
        Timber.tag(tag).i("close() called")
        clearActivity()
        gateway.close()
        artworkScope.cancel()
        httpClient.close()
    }

    /** Releases resources when no gateway session is available. */
    fun closeDirect() {
        Timber.tag(tag).i("closeDirect() called")
        // No clearPresence here (session may be down), but still invalidate in-flight
        // writes and kill the in-flight image resolution.
        invalidateArtwork()
        gateway.close()
        artworkScope.cancel()
        httpClient.close()
    }

    private suspend fun resolveImage(image: String): String? {
        if (image.isBlank()) return null
        return if (image.startsWith("mp:") || image.startsWith("http")) {
            ArtworkCache.getOrFetch(image) {
                resolveArtworkAsset(image, externalAssetFetcher) {
                    fetchExternalAsset(
                        client = httpClient,
                        applicationId = DiscordRpc.APPLICATION_ID,
                        token = token,
                        imageUrl = image,
                        userAgent = userAgent,
                        superPropertiesBase64 = superPropertiesBase64,
                    )
                }
            }
        } else {
            "mp:$image"
        }
    }

    companion object {
        private const val TAG = "DiscordRpc"

        internal val httpScopeExceptionHandler = CoroutineExceptionHandler { _, e ->
            Timber.tag("DiscordRpc").e(e, "httpScope coroutine failed")
        }

        suspend fun getUserInfo(
            token: String,
            userAgent: String = SuperProperties.userAgent,
            superPropertiesBase64: String? = null,
        ): Result<UserInfo> = runCatching {
            Timber.tag(TAG).i("Fetching user info from Discord API...")
            val client = HttpClient()
            try {
                val response = client.get("https://discord.com/api/v9/users/@me") {
                    header("Authorization", token)
                    header("User-Agent", userAgent)
                    if (superPropertiesBase64 != null) {
                        header("X-Super-Properties", superPropertiesBase64)
                    }
                }
                val text = response.bodyAsText()
                val json = JSONObject(text)
                val id = json.getString("id")
                val username = json.getString("username")
                val name = json.optString("global_name", username)
                val avatarHash = json.optString("avatar")
                val avatar = if (avatarHash.isNotEmpty() && avatarHash != "null") {
                    "https://cdn.discordapp.com/avatars/$id/$avatarHash.png"
                } else null
                Timber.tag(TAG).i("User info fetched successfully")
                UserInfo(id, username, name, avatar)
            } finally {
                client.close()
            }
        }
    }
}

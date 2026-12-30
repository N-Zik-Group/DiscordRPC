package app.n_zik.android.discordrpc.artwork

import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.http.ContentType
import io.ktor.http.contentType
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import timber.log.Timber

@Serializable
private data class ExternalAssetRequest(
    val urls: List<String>,
)

@Serializable
private data class ExternalAssetResponse(
    @SerialName("url")
    val url: String? = null,
    @SerialName("external_asset_path")
    val externalAssetPath: String? = null,
)

internal suspend fun resolveArtworkAsset(
    image: String,
    fetcher: (suspend (String) -> String?)?,
    upload: suspend () -> String?,
): String? {
    val tag = "DiscordRpc"
    if (image.startsWith("mp:")) {
        Timber.tag(tag).d("Image already mp: - $image")
        return image
    }

    // An injected fetcher returning null represents a failed upload.
    val asset = if (fetcher != null) {
        fetcher(image)
    } else {
        Timber.tag(tag).d("Fetching external asset for: $image")
        upload()
    }
    if (asset != null) {
        Timber.tag(tag).i("External asset uploaded: $image -> $asset")
    } else {
        // A cache miss keeps the text-only presence and lets the next update retry.
        Timber.tag(tag).w("External asset upload failed for: $image - not cached, retrying on the next update")
    }
    return asset
}

suspend fun fetchExternalAsset(
    client: HttpClient,
    applicationId: String,
    token: String,
    imageUrl: String,
    userAgent: String,
    superPropertiesBase64: String? = null,
): String? {
    if (imageUrl.startsWith("mp:")) return imageUrl
    val api = "https://discord.com/api/v9/applications/$applicationId/external-assets"
    val imageId = imageUrl.takeLast(20)
    val startTime = System.currentTimeMillis()
    Timber.tag("ExtAssets").d("Uploading external asset: ...$imageId")

    // Cancellable on purpose (upstream parity): the caller's job (the setActivity image
    // resolution, a new event, a clear, a close) owns the cancellation - no NonCancellable
    //
    // shield, so a cancelled upload never lands in the cache or re-sends a stale presence.
    return try {
        val body = Json.encodeToString(ExternalAssetRequest(urls = listOf(imageUrl)))
        val response = client.post(api) {
            header("Authorization", token)
            header("User-Agent", userAgent)
            if (superPropertiesBase64 != null) header("X-Super-Properties", superPropertiesBase64)
            contentType(ContentType.Application.Json)
            setBody(body)
        }
        val uploadTime = System.currentTimeMillis() - startTime
        Timber.tag("ExtAssets").d("Upload completed in ${uploadTime}ms, status=${response.status}")
        val text = response.body<String>()
        val json = Json { ignoreUnknownKeys = true }
        val list = json.decodeFromString<List<ExternalAssetResponse>>(text)
        val result = list.firstOrNull()?.externalAssetPath?.let { "mp:$it" }
        if (result != null) {
            Timber.tag("ExtAssets").i("Asset uploaded: ...$imageId -> $result")
        } else {
            Timber.tag("ExtAssets").w("Asset upload returned no path for ...$imageId, response: $text")
        }
        result
    } catch (e: CancellationException) {
        // Propagate the cancellation (the caller's job owns it) - nothing is cached,
        // nothing is logged as a network failure.
        throw e
    } catch (e: Exception) {
        Timber.tag("ExtAssets").e(e, "Asset upload failed for: ...$imageId")
        null
    }
}

package app.n_zik.android.discordrpc.gateway.client

import java.util.Collections
import java.util.WeakHashMap
import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttpConfig
import io.ktor.client.engine.okhttp.OkHttpEngine
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.http.HttpHeaders
import okhttp3.Protocol
import okhttp3.Response
import timber.log.Timber
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket

/** Owns default WebSocket transport setup and its per-engine refusal capture. */
internal object GatewayHttpClient {
    // Match the capture to its configured engine; injected engines do not have a slot.
    private val refusalHolders = Collections.synchronizedMap(WeakHashMap<Any, RefusalHolder>())

    fun create(isNetworkAllowed: () -> Boolean): HttpClient {
        val holder = RefusalHolder()
        val config = OkHttpConfig().apply {
            // Check offline first so only actual HTTP responses reach refusal capture.
            addInterceptor { chain ->
                if (!isNetworkAllowed()) {
                    val request = chain.request()
                    Timber.tag("DiscordGateway").d("offline: short-circuited ${request.method} ${request.url.encodedPath}")
                    return@addInterceptor Response.Builder()
                        .request(request)
                        .protocol(Protocol.HTTP_1_1)
                        .code(503)
                        .message("No network connection")
                        .build()
                }
                chain.proceed(chain.request())
            }
            addInterceptor { chain ->
                val response = chain.proceed(chain.request())
                if (response.code != 101) {
                    holder.value = GatewayWebSocket.UpgradeRefusal(
                        status = response.code,
                        retryAfterSeconds = response.header(HttpHeaders.RetryAfter)?.toLongOrNull(),
                    )
                }
                response
            }
        }
        refusalHolders[config] = holder
        return HttpClient(OkHttpEngine(config)) {
            install(WebSockets)
        }
    }

    fun consumeUpgradeRefusal(client: HttpClient): GatewayWebSocket.UpgradeRefusal? {
        val holder = refusalHolders[client.engine.config] ?: return null
        val refusal = holder.value ?: return null
        holder.value = null
        return refusal
    }

    private class RefusalHolder {
        @Volatile
        var value: GatewayWebSocket.UpgradeRefusal? = null
    }
}

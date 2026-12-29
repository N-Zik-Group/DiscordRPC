// Ktor engine implementations require InternalAPI even in tests.
@file:OptIn(InternalAPI::class)

package app.n_zik.android.discordrpc.gateway.handshake

import kotlin.coroutines.CoroutineContext

import io.ktor.client.HttpClient
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.HttpClientEngineCapability
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.plugins.websocket.WebSocketCapability
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.Headers
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpProtocolVersion
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import io.ktor.util.date.GMTDate
import io.ktor.utils.io.InternalAPI
import io.ktor.websocket.CloseReason
import io.ktor.websocket.DefaultWebSocketSession
import io.ktor.websocket.Frame
import io.ktor.websocket.WebSocketExtension
import io.ktor.websocket.readText
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

import app.n_zik.android.discordrpc.gateway.GatewayWebSocket

// One millisecond gives zero initial jitter and exact integer ticks in virtual time.
internal const val IMMEDIATE_HELLO = """{"op":10,"d":{"heartbeat_interval":1}}"""
internal const val RESUMABLE_READY =
    """{"op":0,"t":"READY","s":1,"d":{"v":10,"session_id":"test-session","resume_gateway_url":"wss://resume.example/abc"}}"""

/** Delivers server frames directly so no relay coroutine can outlive a test. */
internal class FakeWebSocketSession : DefaultWebSocketSession {
    override val coroutineContext: CoroutineContext = Dispatchers.Unconfined
    override var masking: Boolean = false
    override var maxFrameSize: Long = 64 * 1024
    override var pingIntervalMillis: Long = 0L
    override var timeoutMillis: Long = 0L
    override val closeReason = CompletableDeferred<CloseReason>()
    override val incoming: Channel<Frame> = Channel(Channel.UNLIMITED)
    override val outgoing: Channel<Frame> = Channel(Channel.UNLIMITED)
    override val extensions: List<WebSocketExtension<out Any>> = emptyList()

    fun feed(frame: Frame) {
        if (frame is Frame.Close) {
            closeReason.complete(frame.toCloseReason())
            incoming.close()
        } else {
            incoming.trySend(frame)
        }
    }

    override suspend fun send(frame: Frame) {
        outgoing.send(frame)
        // Echo the local close so the gateway receive loop can finish.
        if (frame is Frame.Close) feed(frame)
    }

    // Ktor 3's Frame.Close carries the reason as payload: 2-byte code + UTF-8 message.
    private fun Frame.Close.toCloseReason(): CloseReason {
        val data = this.data
        val code = if (data.size >= 2) {
            (((data[0].toInt() and 0xFF) shl 8) or (data[1].toInt() and 0xFF)).toShort()
        } else {
            -1
        }
        val message = if (data.size > 2) data.copyOfRange(2, data.size).toString(Charsets.UTF_8) else ""
        return CloseReason(code, message)
    }

    override suspend fun flush() = Unit

    @Deprecated("Use close() to finish a WebSocket session.")
    override fun terminate() {
        closeReason.complete(CloseReason(1000, ""))
        incoming.close()
        outgoing.close()
    }

    override fun start(negotiatedExtensions: List<WebSocketExtension<*>>) = Unit
}

/** Records each attempt before invoking the response script, including refused upgrades. */
internal class ScriptedEngine(
    private val nextResponse: (HttpRequestData) -> HttpResponseData,
) : HttpClientEngine {
    val upgradeUrls = mutableListOf<String>()
    val upgradeCalls: Int get() = upgradeUrls.size

    // Ktor derives the engine's closed state from the Job in its coroutine context:
    // without one the engine reports itself closed before the first request.
    private val job = SupervisorJob()
    override val coroutineContext: CoroutineContext = Dispatchers.Unconfined + job
    override val dispatcher: CoroutineDispatcher = Dispatchers.Unconfined
    override val config: HttpClientEngineConfig = HttpClientEngineConfig()
    override val supportedCapabilities: Set<HttpClientEngineCapability<*>> = setOf(WebSocketCapability)

    override fun close() {
        job.cancel()
    }

    override suspend fun execute(data: HttpRequestData): HttpResponseData {
        upgradeUrls.add(data.url.toString())
        return nextResponse(data)
    }
}

internal fun newGateway(engine: ScriptedEngine, token: String = "t"): GatewayWebSocket = GatewayWebSocket(
    token = token,
    os = "Android",
    browser = "b",
    device = "d",
    clientFactory = { HttpClient(engine) { install(WebSockets) } },
)

internal fun rateLimitResponse(retryAfterSeconds: Long?): HttpResponseData = HttpResponseData(
    statusCode = HttpStatusCode.TooManyRequests,
    requestTime = GMTDate(),
    headers = retryAfterSeconds?.let { headersOf(HttpHeaders.RetryAfter, it.toString()) } ?: Headers.Empty,
    version = HttpProtocolVersion.HTTP_1_1,
    body = ByteArray(0),
    callContext = Dispatchers.Unconfined + SupervisorJob(),
)

internal fun upgradeResponse(session: FakeWebSocketSession): HttpResponseData = HttpResponseData(
    statusCode = HttpStatusCode.SwitchingProtocols,
    requestTime = GMTDate(),
    headers = Headers.Empty,
    version = HttpProtocolVersion.HTTP_1_1,
    body = session,
    callContext = Dispatchers.Unconfined + SupervisorJob(),
)

internal fun drain(session: FakeWebSocketSession): List<String> = buildList {
    while (true) {
        val frame = session.outgoing.tryReceive().getOrNull() ?: break
        if (frame is Frame.Text) add(frame.readText())
    }
}

internal fun framesOfOp(frames: List<String>, op: Int): List<JsonObject> =
    frames.map { Json.parseToJsonElement(it).jsonObject }
        .filter { it["op"]?.jsonPrimitive?.intOrNull == op }

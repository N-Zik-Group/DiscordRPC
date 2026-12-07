// The ScriptedEngine below implements ktor's HttpClientEngine, which is @InternalAPI in Ktor 3
// (engine implementations are an internal extension point). The opt-in is test-only: production
//
// code never implements an engine.
@file:OptIn(InternalAPI::class)

package com.metrolist.music.discordrpc

import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.HttpClientEngineCapability
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.plugins.websocket.WebSocketCapability
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.utils.io.InternalAPI
import io.ktor.websocket.CloseReason
import io.ktor.websocket.DefaultWebSocketSession
import io.ktor.websocket.Frame
import io.ktor.websocket.WebSocketExtension
import io.ktor.websocket.WebSocketSession
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlin.coroutines.CoroutineContext

/**
 * In-memory [DefaultWebSocketSession] (pass-through for Ktor's convertSessionToDefault)
 * backed by two channels. [feed] writes server frames: a Close frame completes
 * [closeReason] with its exact reason and ends [incoming] (the channel the gateway
 * actually reads), mirroring how a real session terminates on a remote close.
 */
internal class FakeWebSocketSession : WebSocketSession, DefaultWebSocketSession {
    override val coroutineContext: CoroutineContext = Dispatchers.Unconfined
    override var masking: Boolean = false
    override var maxFrameSize: Long = 64 * 1024
    override var pingIntervalMillis: Long = 0L
    override var timeoutMillis: Long = 0L
    override val closeReason = CompletableDeferred<CloseReason>()
    override val incoming: Channel<Frame> = Channel(Channel.UNLIMITED)
    override val outgoing: Channel<Frame> = Channel(Channel.UNLIMITED)
    override val extensions: List<WebSocketExtension<out Any>> = emptyList()

    private val writeIncoming: Channel<Frame> = Channel(Channel.UNLIMITED)

    init {
        launch {
            for (frame in writeIncoming) {
                if (frame is Frame.Close) {
                    if (!closeReason.isCompleted) closeReason.complete(frame.toCloseReason())
                    incoming.close()
                } else {
                    incoming.trySend(frame)
                }
            }
        }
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

    /** Delivers a server frame to the gateway (Text or Close). */
    fun feed(frame: Frame) {
        writeIncoming.trySend(frame)
    }

    override suspend fun flush() {
    }

    override fun terminate() {
        writeIncoming.close()
        incoming.close()
        outgoing.close()
        if (!closeReason.isCompleted) closeReason.complete(CloseReason(1000, ""))
    }

    override fun start(extensions: List<WebSocketExtension<*>>) {
    }
}

/**
 * Engine that answers upgrade requests from a script. Ktor 3's WebSockets plugin reads the
 * refusal from the response (status != 101 with the request body still a WebSocketContent),
 * so a plain 429 [HttpResponseData] produces the same exception production sees.
 */
internal class ScriptedEngine(
    private val nextResponse: (HttpRequestData) -> HttpResponseData,
) : HttpClientEngine {
    var upgradeCalls = 0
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

    override suspend fun execute(request: HttpRequestData): HttpResponseData {
        upgradeCalls++
        return nextResponse(request)
    }
}

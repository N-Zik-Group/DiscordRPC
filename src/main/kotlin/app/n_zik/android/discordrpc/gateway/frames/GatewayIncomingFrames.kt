package app.n_zik.android.discordrpc.gateway.frames

import io.ktor.websocket.Frame
import io.ktor.websocket.readText
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.serialization.json.Json
import timber.log.Timber
import app.n_zik.android.discordrpc.entities.protocol.Payload

internal suspend fun collectGatewayIncomingFrames(
    incoming: ReceiveChannel<Frame>,
    json: Json,
    generation: Int,
    activeGeneration: () -> Int,
    tag: String,
    onPayload: suspend (Payload) -> Unit,
) {
    try {
        incoming.receiveAsFlow().collect { frame ->
            // Upstream also rejects frames from superseded sessions.
            if (generation != activeGeneration()) {
                Timber.tag(tag).w("Ignoring frame from stale session (generation=$generation, active=${activeGeneration()})")
                return@collect
            }
            when (frame) {
                is Frame.Text -> {
                    val text = frame.readText()
                    try {
                        val payload = json.decodeFromString<Payload>(text)
                        onPayload(payload)
                    } catch (e: Exception) {
                        Timber.tag(tag).w(e, "Failed to decode payload (${text.length} bytes)")
                    }
                }
                else -> {
                    Timber.tag(tag).v("Ignored frame type: ${frame::class.simpleName}")
                }
            }
        }
    } catch (e: Exception) {
        Timber.tag(tag).e(e, "WebSocket receive flow ended with exception")
    }
}

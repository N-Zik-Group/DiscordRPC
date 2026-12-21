package app.n_zik.android.discordrpc.gateway.presence

import app.n_zik.android.discordrpc.entities.activity.Presence
import kotlinx.coroutines.delay
import timber.log.Timber
import kotlin.time.Duration.Companion.milliseconds

import app.n_zik.android.discordrpc.gateway.session.clearPresencePayload
import app.n_zik.android.discordrpc.gateway.session.normalizePresencePayload

internal class GatewayPresence(
    private val tag: String,
    private val sessionEstablished: () -> Boolean,
    private val closedOrAbandoned: () -> Boolean,
    private val send: suspend (Presence) -> Unit,
) {
    private var lastPresence: Presence? = null

    suspend fun update(presence: Presence, staleCheck: (() -> Boolean)?) {
        Timber.tag(tag).d("updatePresence: waiting for sessionEstablished...")
        val startTime = System.currentTimeMillis()
        var waited = 0L
        while (!sessionEstablished()) {
            delay(10.milliseconds)
            waited += 10
            if (waited > 30_000L) {
                Timber.tag(tag).w("updatePresence: timed out waiting for session (30s)")
                return
            }
            // close() released the client, or the gateway abandoned its retry budget:
            // the session can never come up - do not sit out the full 30 s for nothing.
            if (closedOrAbandoned()) {
                Timber.tag(tag).w("updatePresence: gateway closed or abandoned while waiting - aborting early")
                return
            }
        }
        // The wait above can take up to 30s: re-validate staleness right before
        // writing, not only at the call site, or a superseded presence could still
        // land after a newer activity/clear arrived during the wait.
        if (staleCheck != null && !staleCheck()) {
            Timber.tag(tag).w("updatePresence: superseded while waiting for session - skipping")
            return
        }
        Timber.tag(tag).d("updatePresence: session ready after ${System.currentTimeMillis() - startTime}ms")
        val presenceToSend = normalizePresencePayload(presence)
        lastPresence = presenceToSend
        Timber.tag(tag).i("-> PRESENCE_UPDATE: activities=${presenceToSend.activities.size}")
        send(presenceToSend)
        Timber.tag(tag).d("updatePresence: sent in ${System.currentTimeMillis() - startTime}ms")
    }

    suspend fun resend() {
        val presence = lastPresence ?: return
        Timber.tag(tag).i("Re-sending last presence after session recovery")
        send(presence)
    }

    suspend fun clear() {
        if (sessionEstablished()) {
            Timber.tag(tag).i("-> PRESENCE_UPDATE (clearing)")
            send(clearPresencePayload())
        }
        // A later READY or RESUMED must not restore a cleared presence.
        lastPresence = null
        Timber.tag(tag).d("clearPresence: lastPresence cleared (no stale re-send on reconnect)")
    }
}

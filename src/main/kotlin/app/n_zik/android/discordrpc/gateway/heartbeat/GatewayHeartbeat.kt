package app.n_zik.android.discordrpc.gateway.heartbeat

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import timber.log.Timber

internal class GatewayHeartbeat(
    private val scope: CoroutineScope,
    private val tag: String,
    private val interval: () -> Long,
    private val connected: () -> Boolean,
    private val applyJitter: (Long) -> Long,
    private val sendHeartbeat: suspend () -> Unit,
    private val reconnect: suspend () -> Unit,
) {
    private var heartbeatJob: Job? = null
    private var heartbeatWatchdogJob: Job? = null
    private var lastHeartbeatAckReceivedAt = 0L

    suspend fun startHandshake(
        shouldResume: Boolean,
        sendIdentify: suspend () -> Unit,
        sendResume: suspend () -> Unit,
        onFirstHeartbeat: (jitter: Long?) -> Unit,
    ) {
        if (shouldResume) {
            // Keep the upstream order: jittered first heartbeat, then RESUME.
            val jitter = (0..<interval()).random()
            onFirstHeartbeat(jitter)
            delay(jitter)
            sendHeartbeat()
            start()
            sendResume()
        } else {
            // READY needs the first heartbeat. Send it immediately after IDENTIFY so the
            // full HELLO jitter does not delay READY and the first presence update.
            sendIdentify()
            onFirstHeartbeat(null)
            sendHeartbeat()
            start()
        }
    }

    private fun start() {
        startHeartbeatLoop()
        startHeartbeatWatchdog()
    }

    fun acknowledge() {
        lastHeartbeatAckReceivedAt = System.currentTimeMillis()
    }

    fun cancel() {
        heartbeatJob?.cancel()
        heartbeatWatchdogJob?.cancel()
    }

    private fun startHeartbeatLoop() {
        heartbeatJob?.cancel()
        // Keep the jittered cadence fixed through this session.
        val jitteredInterval = applyJitter(interval())
        heartbeatJob = scope.launch {
            Timber.tag(tag).d("Heartbeat loop started (interval=${interval()}ms, jittered=${jitteredInterval}ms)")
            acknowledge()
            while (isActive) {
                delay(jitteredInterval)
                sendHeartbeat()
            }
            Timber.tag(tag).d("Heartbeat loop ended")
        }
    }

    private fun startHeartbeatWatchdog() {
        heartbeatWatchdogJob?.cancel()
        heartbeatWatchdogJob = scope.launch {
            val threshold = (interval() * 2).coerceAtLeast(10_000L)
            while (isActive) {
                delay(threshold)
                val elapsed = System.currentTimeMillis() - lastHeartbeatAckReceivedAt
                if (elapsed >= threshold && connected()) {
                    Timber.tag(tag).w("Heartbeat ACK not received for ${elapsed}ms, forcing reconnect")
                    reconnect()
                }
            }
        }
    }
}

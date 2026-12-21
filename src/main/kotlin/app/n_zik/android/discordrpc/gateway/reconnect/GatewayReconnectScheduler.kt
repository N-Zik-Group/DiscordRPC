package app.n_zik.android.discordrpc.gateway.reconnect

import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import timber.log.Timber
import app.n_zik.android.discordrpc.gateway.GatewayWebSocket

internal class GatewayReconnectScheduler(
    private val scope: CoroutineScope,
    private val tag: String,
    private val connect: () -> Unit,
) {
    private var job: Job? = null
    private var currentReconnectDelay = INITIAL_RECONNECT_DELAY
    private val attemptsCounter = AtomicInteger(0)
    private val abandonedState = MutableStateFlow(false)

    val attempts: Int get() = attemptsCounter.get()
    val abandoned: StateFlow<Boolean> = abandonedState

    fun resetBudget() {
        attemptsCounter.set(0)
        abandonedState.update { false }
    }

    fun onConnected() {
        currentReconnectDelay = INITIAL_RECONNECT_DELAY
        resetBudget()
    }

    fun cancel() {
        job?.cancel()
    }

    fun startAttempt(establish: suspend () -> Unit) {
        cancel()
        job = scope.launch { establish() }
    }

    private fun beginAttempt(): Boolean {
        if (attemptsCounter.get() >= GatewayWebSocket.MAX_RECONNECT_ATTEMPTS) {
            if (!abandonedState.value) {
                Timber.tag(tag).e("Reconnection abandoned after $attempts attempts. RPC stays offline until a manual connect()")
                abandonedState.update { true }
            }
            return false
        }
        attemptsCounter.incrementAndGet()
        return true
    }

    suspend fun retryAfterRemoteReconnect() {
        if (!beginAttempt()) return
        delay(GatewayReconnectPolicy.IMMEDIATE_RECONNECT_DELAY)
        connect()
    }

    fun schedule(intentionalClose: Boolean, rateLimited: Boolean, retryAfterSeconds: Long?) {
        if (intentionalClose) {
            Timber.tag(tag).d("scheduleReconnection: intentionalClose=true, skipping")
            return
        }
        if (!beginAttempt()) return
        val delay = GatewayReconnectPolicy.reconnectDelayFor(rateLimited, retryAfterSeconds, currentReconnectDelay)
        Timber.tag(tag).d("scheduleReconnection: delay=${delay.inWholeSeconds}s attempt=$attempts rateLimited=$rateLimited")
        startAttempt {
            delay(delay)
            currentReconnectDelay = (currentReconnectDelay * 2).coerceAtMost(MAX_RECONNECT_DELAY)
            Timber.tag(tag).d("Reconnection delay elapsed, calling connect()")
            connect()
        }
    }

    private companion object {
        val INITIAL_RECONNECT_DELAY = 1.seconds
        val MAX_RECONNECT_DELAY = 60.seconds
    }
}

package app.n_zik.android.discordrpc.gateway

import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration
import io.ktor.client.HttpClient
import io.ktor.client.plugins.websocket.DefaultClientWebSocketSession
import io.ktor.client.plugins.websocket.webSocketSession
import io.ktor.client.request.header
import io.ktor.websocket.CloseReason
import io.ktor.websocket.close
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.decodeFromJsonElement
import timber.log.Timber
import app.n_zik.android.discordrpc.entities.protocol.HeartbeatResponse
import app.n_zik.android.discordrpc.entities.protocol.OpCode
import app.n_zik.android.discordrpc.entities.protocol.Payload
import app.n_zik.android.discordrpc.entities.activity.Presence
import app.n_zik.android.discordrpc.entities.session.Ready
import app.n_zik.android.discordrpc.gateway.heartbeat.GatewayHeartbeat
import app.n_zik.android.discordrpc.gateway.client.GatewayHttpClient
import app.n_zik.android.discordrpc.gateway.presence.GatewayPresence
import app.n_zik.android.discordrpc.gateway.frames.collectGatewayIncomingFrames
import app.n_zik.android.discordrpc.gateway.frames.encodeGatewayFrame
import app.n_zik.android.discordrpc.gateway.session.heartbeatPayload
import app.n_zik.android.discordrpc.gateway.session.identifyPayload
import app.n_zik.android.discordrpc.gateway.reconnect.GatewayReconnectPolicy
import app.n_zik.android.discordrpc.gateway.reconnect.GatewayReconnectScheduler
import app.n_zik.android.discordrpc.gateway.reconnect.RemoteCloseAction
import app.n_zik.android.discordrpc.gateway.session.resumePayload

import app.n_zik.android.discordrpc.DiscordRpc

// open: the module's unit tests subclass it with a recording/fake gateway (see
// DiscordRpcConnectionStaleGuardTest) without pulling in a mocking framework.
open class GatewayWebSocket(
    private val token: String,
    private val os: String,
    private val browser: String,
    private val device: String,
    private val gatewayUrl: String = GATEWAY_URL,
    private val clientFactory: () -> HttpClient = {
        GatewayHttpClient.create { offlineGate?.invoke() != false }
    },
) : CoroutineScope {
    private val job = SupervisorJob()
    override val coroutineContext = job + DiscordRpc.backgroundDispatcher + gatewayExceptionHandler
    private val tag = "DiscordGateway"

    private val client = clientFactory()
    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    private var session: DefaultClientWebSocketSession? = null
    private var sessionId: String? = null
    private var sequence = 0
    private var resumeUrl: String? = null
    private var heartbeatInterval = 0L
    private var connected = false
    private var sessionEstablished = false
    private val reconnectScheduler = GatewayReconnectScheduler(this, tag, ::connectInternal)
    private var intentionalClose = false
    private var closed = false
    private val heartbeat = GatewayHeartbeat(
        scope = this,
        tag = tag,
        interval = { heartbeatInterval },
        connected = { connected },
        applyJitter = { applyHeartbeatJitter(it) },
        sendHeartbeat = ::sendHeartbeat,
        reconnect = ::handleReconnect,
    )
    private val presenceState = GatewayPresence(
        tag = tag,
        sessionEstablished = { sessionEstablished },
        closedOrAbandoned = { closed || reconnectAbandoned.value },
        send = { send(op = OpCode.PRESENCE_UPDATE, d = it) },
    )

    /** True once the gateway gave up retrying (see [MAX_RECONNECT_ATTEMPTS]). */
    val reconnectAbandoned: StateFlow<Boolean> = reconnectScheduler.abandoned

    private val _terminalCloseCode = MutableStateFlow<Int?>(null)

    /**
     * Terminal close code that ended the session (currently only 4004 - invalid token), or
     * null when none is pending. Cleared by a manual [connect] so a fresh attempt starts
     * from a clean slate (item 9: the app surfaces this as a durable error banner).
     */
    val terminalCloseCode: StateFlow<Int?> = _terminalCloseCode

    /**
     * Generation counter of the connection attempts (upstream parity:
     * DiscordGateway.activeWebSocketId). Each attempt claims a generation in
     * [connectInternal] before opening the socket; the receive loop, [handleDisconnect]
     * and the attempt's failure handler only act while that generation is still the
     * active one, so a close event from a session that has already been superseded
     * (reconnection) or invalidated ([close]) is ignored instead of resetting the live
     * session's state or scheduling a ghost reconnection.
     */
    private val sessionGeneration = AtomicInteger(0)

    /** Consecutive failed automatic reconnections; exposed for tests. */
    internal val reconnectAttempts: Int get() = reconnectScheduler.attempts

    /** Refusal read by the connection attempt when Ktor cannot expose the raw response. */
    @Volatile
    internal var lastUpgradeRefusal: UpgradeRefusal? = null

    /** Upgrade response status and optional Retry-After seconds. */
    internal data class UpgradeRefusal(val status: Int, val retryAfterSeconds: Long?)

    internal fun consumeCapturedUpgradeRefusal() {
        GatewayHttpClient.consumeUpgradeRefusal(client)?.let { lastUpgradeRefusal = it }
    }

    open fun isSessionEstablished(): Boolean = sessionEstablished

    /**
     * Manual connection request (app-level: user reconnect, next setActivity after a
     * disconnect). Resets the reconnection budget so a fresh attempt cycle starts.
     */
    fun connect() {
        reconnectScheduler.resetBudget()
        _terminalCloseCode.update { null }
        connectInternal()
    }

    private fun connectInternal() {
        if (closed) {
            Timber.tag(tag).w("connect() called after close() - client already released, ignoring")
            return
        }
        if (connected) {
            Timber.tag(tag).d("connect() called but already connected")
            return
        }
        if (!isActive) {
            Timber.tag(tag).w("connect() called but scope is not active - was close() called?")
            return
        }
        Timber.tag(tag).i("Connecting to Gateway...")
        intentionalClose = false
        // Claim this attempt's generation (upstream parity: a fresh activeWebSocketId per
        // connection) before anything else, so a session opened after close() or after a
        //
        // competing connection is born stale - and a superseded attempt can detect it.
        val generation = sessionGeneration.incrementAndGet()
        // A superseded live session's heartbeat/watchdog must not keep firing against the
        // replacement socket before its own HELLO: its handleDisconnect returns early on
        //
        // the stale-generation guard and would never cancel them (they are siblings of the
        // scope, not children of the superseded attempt).
        heartbeat.cancel()
        reconnectScheduler.startAttempt {
            try {
                establishConnection(generation)
            } catch (e: Exception) {
                // A superseded attempt must not cancel the job for the live generation.
                if (generation == sessionGeneration.get()) {
                    Timber.tag(tag).e(e, "establishConnection() threw unhandled exception")
                    scheduleReconnection()
                } else {
                    Timber.tag(tag).w("Superseded attempt (generation=$generation, active=${sessionGeneration.get()}) - not scheduling a reconnection")
                }
            }
        }
    }

    private suspend fun establishConnection(generation: Int) {
        val url = resumeUrl ?: gatewayUrl
        val systemLocale = Locale.getDefault().toString().replace('_', '-')
        Timber.tag(tag).d("establishConnection: url=$url locale=$systemLocale generation=$generation")

        val ws = try {
            client.webSocketSession(url) {
                header("User-Agent", USER_AGENT)
                header("Accept-Language", systemLocale)
            }
        } catch (e: Exception) {
            // The interceptor sees the response before Ktor converts it to an exception.
            consumeCapturedUpgradeRefusal()
            val refusal = lastUpgradeRefusal
            lastUpgradeRefusal = null
            Timber.tag(tag).e(e, "WebSocket connection to $url failed" + if (refusal != null) " (HTTP ${refusal.status})" else "")
            connected = false
            if (refusal?.status == 429) {
                scheduleReconnection(rateLimited = true, retryAfterSeconds = refusal.retryAfterSeconds)
                return
            }
            throw e
        }

        // Upstream parity (DiscordGateway.onOpen L172): only a session whose generation is
        // still the active one becomes THE session; a superseded one is closed and ignored.
        if (generation != sessionGeneration.get()) {
            Timber.tag(tag).w("Session opened but already superseded (generation=$generation, active=${sessionGeneration.get()}) - dropping it")
            runCatching { ws.close(CloseReason(1000, "Superseded")) }
            return
        }

        session = ws
        connected = true
        reconnectScheduler.onConnected()
        Timber.tag(tag).i("WebSocket connected to $url")

        collectGatewayIncomingFrames(ws.incoming, json, generation, sessionGeneration::get, tag, ::handlePayload)

        if (!intentionalClose) {
            Timber.tag(tag).d("WebSocket receive flow ended normally, handling disconnect")
            handleDisconnect(generation, ws)
        }
    }

    private suspend fun handlePayload(payload: Payload) {
        // Sequence guard (upstream parity: handleFrame L241-244): only a non-zero sequence
        // advances the counter - an `s: 0` payload must never reset it, or RESUME would
        //
        // replay with seq 0 and the heartbeat would send `d: null` mid-session.
        val s = payload.s
        if (s != null && s > 0) {
            sequence = s
        }

        when (payload.op) {
            OpCode.DISPATCH -> {
                Timber.tag(tag).d("DISPATCH | seq=$sequence | event=${payload.t}")
                handleDispatch(payload)
            }
            OpCode.HEARTBEAT -> {
                Timber.tag(tag).d("<- HEARTBEAT (server-requested)")
                sendHeartbeat()
            }
            OpCode.RECONNECT -> {
                Timber.tag(tag).w("<- RECONNECT - server requested reconnect")
                handleReconnect()
            }
            OpCode.INVALID_SESSION -> {
                // canResume is decoded once, in handleInvalidSession (single-decode cleanup).
                Timber.tag(tag).w("<- INVALID_SESSION")
                handleInvalidSession(payload)
            }
            OpCode.HELLO -> {
                Timber.tag(tag).d("<- HELLO - starting handshake")
                handleHello(payload)
            }
            OpCode.HEARTBEAT_ACK -> {
                heartbeat.acknowledge()
                Timber.tag(tag).v("<- HEARTBEAT_ACK")
            }
            else -> {
                Timber.tag(tag).d("<- op=${payload.op} (${payload.op?.name})")
            }
        }
    }

    private suspend fun handleHello(payload: Payload) {
        val hello = json.decodeFromJsonElement<HeartbeatResponse>(checkNotNull(payload.d) { "Missing gateway event data" })
        heartbeatInterval = hello.heartbeatInterval
        Timber.tag(tag).i("HELLO: heartbeat_interval=${heartbeatInterval}ms")

        heartbeat.startHandshake(
            shouldResume = sessionId != null && sequence > 0,
            sendIdentify = {
                Timber.tag(tag).i("Sending Identify (fresh session)")
                sendIdentify()
            },
            sendResume = {
                Timber.tag(tag).i("Resuming gateway session")
                // Resume reads the live ID after the heartbeat. A reset invalidates this attempt.
                sendResume(checkNotNull(sessionId) { "Session reset before resume" })
            },
            onFirstHeartbeat = { jitter ->
                if (jitter == null) Timber.tag(tag).d("First heartbeat sent immediately (no jitter)")
                else Timber.tag(tag).d("First heartbeat with jitter=${jitter}ms")
            },
        )
    }

    private suspend fun handleDispatch(payload: Payload) {
        when (payload.t) {
            "READY" -> {
                val ready = json.decodeFromJsonElement<Ready>(checkNotNull(payload.d) { "Missing gateway event data" })
                sessionId = ready.sessionId
                // Upstream parity: the resume URL is used as-is (no query rewrite), the
                // gateway's v=10 URL already carries the encoding params.
                resumeUrl = ready.resumeGatewayUrl
                sessionEstablished = true
                Timber.tag(tag).i("READY received")
                presenceState.resend()
            }
            "RESUMED" -> {
                sessionEstablished = true
                Timber.tag(tag).i("RESUMED - session re-established")
                presenceState.resend()
            }
            else -> {
                Timber.tag(tag).d("Unhandled dispatch: ${payload.t}")
            }
        }
    }

    private suspend fun handleReconnect() {
        session?.close(CloseReason(4000, "Reconnect requested"))
    }

    private suspend fun handleInvalidSession(payload: Payload) {
        val canResume = payload.d?.let { json.decodeFromJsonElement<Boolean>(it) } ?: false
        Timber.tag(tag).w("<- INVALID_SESSION | canResume=$canResume")
        if (!canResume) {
            // Reset before the close so the reconnection on the fresh socket identifies
            // instead of resuming a dead session (upstream parity: L284-289).
            Timber.tag(tag).i("INVALID_SESSION: cannot resume - resetting session state")
            sessionId = null
            sequence = 0
            resumeUrl = null
            sessionEstablished = false
        } else {
            Timber.tag(tag).i("INVALID_SESSION: resumable - state kept for the resume on the fresh socket")
        }
        // Always close with 4000 (upstream parity: L291, in both cases), no resume/identify
        // in situ on an invalidated socket. The reconnect flows through the existing 4000
        //
        // path on a NEW socket: resume if session+seq>0, identify otherwise.
        session?.close(CloseReason(4000, "Invalid session"))
    }

    private suspend fun handleDisconnect(generation: Int, ws: DefaultClientWebSocketSession) {
        // Stale-close guard (upstream parity: handleClose L306-313): a close event from a
        // session that is no longer the active one (superseded by a reconnection, or the
        //
        // gateway was closed) must not reset the live session's state or trigger anything.
        if (generation != sessionGeneration.get()) {
            Timber.tag(tag).w("Ignoring stale disconnect (generation=$generation, active=${sessionGeneration.get()})")
            return
        }
        heartbeat.cancel()
        connected = false
        sessionEstablished = false
        // Read the close reason from the session that actually closed, not from `session`
        // (which may already point at the replacement session of a newer connection).
        val reason = ws.closeReason.await()
        val code = reason?.code?.toInt() ?: -1
        val message = reason?.message ?: "unknown"
        Timber.tag(tag).w("Disconnected: code=$code reason=$message")

        when (GatewayReconnectPolicy.remoteCloseAction(code)) {
            RemoteCloseAction.CLEAN -> {
                // A manual connect() or the next setActivity can re-establish the connection.
                Timber.tag(tag).i("Clean remote close (1000), resetting session, no reconnect")
                sessionId = null
                sequence = 0
                resumeUrl = null
            }
            RemoteCloseAction.INVALID_TOKEN -> {
                Timber.tag(tag).e("Token invalid (4004), will not reconnect")
                // A later connect() must not try to resume a session associated with a dead token.
                _terminalCloseCode.update { 4004 }
                sessionId = null
                sequence = 0
                resumeUrl = null
            }
            RemoteCloseAction.FATAL -> {
                Timber.tag(tag).e("Close code $code - fatal, will not reconnect")
            }
            RemoteCloseAction.RESET_AND_RETRY -> {
                Timber.tag(tag).i("Session invalidated ($code), clearing state and reconnecting")
                sessionId = null
                sequence = 0
                resumeUrl = null
                scheduleReconnection()
            }
            RemoteCloseAction.RETRY_IMMEDIATELY -> {
                Timber.tag(tag).d("Close code 4000 - immediate reconnect")
                reconnectScheduler.retryAfterRemoteReconnect()
            }
            RemoteCloseAction.RETRY_WITH_BACKOFF -> {
                Timber.tag(tag).d("Close code $code - scheduling reconnection")
                scheduleReconnection()
            }
        }
    }

    private suspend fun sendIdentify() {
        val payload = identifyPayload(token, os, browser, device)
        Timber.tag(tag).i("-> IDENTIFY: os=$os browser=$browser device=$device")
        send(op = OpCode.IDENTIFY, d = payload)
    }

    private suspend fun sendResume(sid: String) {
        Timber.tag(tag).i("Sending gateway resume")
        send(op = OpCode.RESUME, d = resumePayload(token, sid, sequence))
    }

    private suspend fun sendHeartbeat() {
        val seq = heartbeatPayload(sequence)
        Timber.tag(tag).v("-> HEARTBEAT seq=$seq")
        send(op = OpCode.HEARTBEAT, d = seq)
    }

    private fun scheduleReconnection(rateLimited: Boolean = false, retryAfterSeconds: Long? = null) {
        reconnectScheduler.schedule(intentionalClose, rateLimited, retryAfterSeconds)
    }
    internal fun reconnectDelayFor(rateLimited: Boolean, retryAfterSeconds: Long?, currentDelay: Duration): Duration =
        GatewayReconnectPolicy.reconnectDelayFor(rateLimited, retryAfterSeconds, currentDelay)

    internal fun applyJitter(base: Duration, ratio: Double = RECONNECT_JITTER): Duration =
        GatewayReconnectPolicy.applyJitter(base, ratio)

    internal fun applyHeartbeatJitter(interval: Long, ratio: Double = HEARTBEAT_JITTER): Long =
        GatewayReconnectPolicy.applyHeartbeatJitter(interval, ratio)

    internal fun reconnectsOnClose(code: Int): Boolean = GatewayReconnectPolicy.reconnectsOnClose(code)

    open suspend fun updatePresence(presence: Presence, staleCheck: (() -> Boolean)? = null) =
        presenceState.update(presence, staleCheck)

    open suspend fun clearPresence() = presenceState.clear()

    private suspend inline fun <reified T> send(op: OpCode, d: T?) {
        if (session?.isActive == true) {
            val frame = encodeGatewayFrame(json, op, d)
            session?.send(frame)
        } else {
            Timber.tag(tag).w("Cannot send ${op.name}: session is not active")
        }
    }

    fun close() {
        Timber.tag(tag).i("close() called - stopping connection")
        intentionalClose = true
        // Terminal: the client is released below, so a later connect()/setActivity() on
        // this instance must not start attempts against a dead client (they would burn
        //
        // the reconnection budget and flip reconnectAbandoned - a false toast).
        closed = true
        // Invalidate the active generation: the dying session's close event must be
        // ignored by handleDisconnect instead of resetting state or scheduling anything.
        sessionGeneration.incrementAndGet()
        reconnectScheduler.cancel()
        heartbeat.cancel()
        launch {
            try {
                session?.close()
            } catch (error: Exception) {
                Timber.tag(tag).d("Gateway close unavailable (%s)", error.javaClass.simpleName)
            }
            // Release the client only after the session close handshake: its engine (OkHttp
            // dispatcher + connection pool) hosts the socket, and shutting it down first would
            //
            // drop the close frame. Upstream parity: DiscordGateway.closeHttp().
            client.close()
        }
        connected = false
        sessionEstablished = false
    }

    companion object {
        private const val GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json"
        private const val USER_AGENT = "Discord-Android/314013;RNA"

        /**
         * Root-level offline gate, wired by the app at startup (MainApplication).
         * When non-null and false, the WebSocket upgrade request short-circuits with
         * a synthetic 503 before leaving the process. Read live per request. Null
         * until wired keeps the module self-contained for tests/standalone use.
         */
        @Volatile
        var offlineGate: (() -> Boolean)? = null

        internal val gatewayExceptionHandler = CoroutineExceptionHandler { _, e ->
            Timber.tag("DiscordGateway").e(e, "GatewayWebSocket scope coroutine failed")
        }


        /** Automatic reconnections allowed before the gateway gives up (upstream parity). */
        internal const val MAX_RECONNECT_ATTEMPTS = 7

        internal const val RECONNECT_JITTER = GatewayReconnectPolicy.RECONNECT_JITTER
        internal const val HEARTBEAT_JITTER = GatewayReconnectPolicy.HEARTBEAT_JITTER
    }
}

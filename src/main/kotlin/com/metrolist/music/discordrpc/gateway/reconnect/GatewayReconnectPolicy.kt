package com.metrolist.music.discordrpc.gateway.reconnect

import kotlin.math.abs
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

internal enum class RemoteCloseAction(val reconnects: Boolean) {
    CLEAN(false),
    INVALID_TOKEN(false),
    FATAL(false),
    RESET_AND_RETRY(true),
    RETRY_IMMEDIATELY(true),
    RETRY_WITH_BACKOFF(true),
}

internal object GatewayReconnectPolicy {
    const val RECONNECT_JITTER = 0.25
    const val HEARTBEAT_JITTER = 0.05
    private const val MIN_RATE_LIMIT_DELAY_SECONDS = 60L
    val IMMEDIATE_RECONNECT_DELAY = 200.milliseconds

    /** Honor rate limits with a 60-second floor, or jitter the current backoff. */
    fun reconnectDelayFor(rateLimited: Boolean, retryAfterSeconds: Long?, currentDelay: Duration): Duration =
        when {
            rateLimited ->
                ((retryAfterSeconds ?: MIN_RATE_LIMIT_DELAY_SECONDS)
                    .coerceAtLeast(MIN_RATE_LIMIT_DELAY_SECONDS) * 1000L).milliseconds
            else -> applyJitter(currentDelay)
        }

    /** Vary delays to spread out retries across clients. */
    fun applyJitter(base: Duration, ratio: Double = RECONNECT_JITTER): Duration {
        val ms = base.inWholeMilliseconds
        if (ms <= 0L) return base
        val delta = (ms * ratio).toLong()
        if (delta <= 0L) return base
        val offset = Random.nextLong(delta + 1)
        return (ms + if (Random.nextBoolean()) offset else -offset).coerceAtLeast(0).milliseconds
    }

    /** Calculate the jittered heartbeat interval used throughout a session. */
    fun applyHeartbeatJitter(interval: Long, ratio: Double = HEARTBEAT_JITTER): Long {
        if (interval <= 0L) return interval
        val delta = (interval * ratio).toLong()
        if (delta <= 0L) return interval
        val offset = abs(Random.nextLong(delta + 1))
        val sign = if (Random.nextBoolean()) -1L else 1L
        return interval + sign * offset
    }

    fun remoteCloseAction(code: Int): RemoteCloseAction =
        when (code) {
            1000 -> RemoteCloseAction.CLEAN
            4004 -> RemoteCloseAction.INVALID_TOKEN
            4014 -> RemoteCloseAction.FATAL
            4006, 4008 -> RemoteCloseAction.RESET_AND_RETRY
            4000 -> RemoteCloseAction.RETRY_IMMEDIATELY
            else -> RemoteCloseAction.RETRY_WITH_BACKOFF
        }

    fun reconnectsOnClose(code: Int): Boolean = remoteCloseAction(code).reconnects
}

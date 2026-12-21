package com.metrolist.music.discordrpc.connection

import kotlinx.coroutines.CompletableDeferred
import com.metrolist.music.discordrpc.GatewayWebSocket
import com.metrolist.music.discordrpc.entities.Presence

/**
 * Stand-in gateway: session always "established" so setActivity never triggers a real
 * connect, and updatePresence optionally parks on a per-call gate (one gate per
 * updatePresence call, in call order) to simulate the in-flight window.
 */
internal class RecordingGateway : GatewayWebSocket("t", "Android", "b", "d") {
    val presences = mutableListOf<Presence>()
    var clearCount = 0
    private var callIndex = 0
    val gates: MutableList<CompletableDeferred<Unit>?> = mutableListOf()

    override fun isSessionEstablished(): Boolean = true

    override suspend fun updatePresence(presence: Presence, staleCheck: (() -> Boolean)?) {
        gates.getOrNull(callIndex)?.await()
        if (staleCheck != null && !staleCheck()) return
        callIndex++
        presences.add(presence)
    }

    override suspend fun clearPresence() {
        clearCount++
    }
}

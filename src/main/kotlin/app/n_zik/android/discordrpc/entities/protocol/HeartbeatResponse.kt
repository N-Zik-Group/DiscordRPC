package app.n_zik.android.discordrpc.entities.protocol

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class HeartbeatResponse(
    @SerialName("heartbeat_interval")
    val heartbeatInterval: Long,
)

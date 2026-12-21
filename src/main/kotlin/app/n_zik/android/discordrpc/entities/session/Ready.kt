package app.n_zik.android.discordrpc.entities.session

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class Ready(
    @SerialName("session_id")
    val sessionId: String? = null,
    @SerialName("resume_gateway_url")
    val resumeGatewayUrl: String? = null,
)

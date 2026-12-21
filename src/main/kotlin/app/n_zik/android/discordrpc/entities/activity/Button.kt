package app.n_zik.android.discordrpc.entities.activity

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class Button(
    @SerialName("label")
    val label: String,
    @SerialName("url")
    val url: String,
)

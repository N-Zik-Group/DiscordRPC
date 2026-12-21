# Consumer rules for the discordrpc module (item 16).
#
# The upstream block this mirrors (Metrolist app/proguard-rules.pro L184-188) keeps
# DiscordRpcManager + its JNI `native <methods>` — there is no JNI layer in this fork,
# so the keep is restricted to the module's PUBLIC API that the host app links against.
# Internal classes (ArtworkCache, RefusalHolder, the test seams) are not kept.

## Public API surface
-keep class app.n_zik.android.discordrpc.DiscordRpc { *; }
-keep class app.n_zik.android.discordrpc.connection.DiscordRpcConnection { *; }
-keep class app.n_zik.android.discordrpc.gateway.GatewayWebSocket { *; }
-keep class app.n_zik.android.discordrpc.connection.ActivityType { *; }
-keep class app.n_zik.android.discordrpc.client.SuperProperties { *; }
-keep class app.n_zik.android.discordrpc.account.UserInfo { *; }
-keep class app.n_zik.android.discordrpc.entities.** { *; }

## Top-level public entry point (ExternalAssets.kt -> fetchExternalAsset)
-keep class app.n_zik.android.discordrpc.artwork.ExternalAssetsKt {
    public static *;
}

## kotlinx-serialization: @Serializable metadata + @SerialName survive minification
## (upstream parity: app/proguard-rules.pro L190-191)
-keepattributes *Annotation*

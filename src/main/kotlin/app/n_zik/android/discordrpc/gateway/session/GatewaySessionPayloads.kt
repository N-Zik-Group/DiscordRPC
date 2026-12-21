package app.n_zik.android.discordrpc.gateway.session

import android.os.Build
import app.n_zik.android.discordrpc.entities.session.ClientState
import app.n_zik.android.discordrpc.entities.session.Identify
import app.n_zik.android.discordrpc.entities.session.IdentifyProperties
import app.n_zik.android.discordrpc.entities.activity.Presence
import app.n_zik.android.discordrpc.entities.session.Resume
import java.util.Locale

internal fun identifyPayload(token: String, os: String, browser: String, device: String): Identify =
    Identify(
        token = token,
        properties = IdentifyProperties(
            os = os,
            browser = browser,
            device = device,
            systemLocale = Locale.getDefault().toString(),
            clientVersion = "314.13 - Stable",
            releaseChannel = "googleRelease",
            osVersion = Build.VERSION.RELEASE,
            osSdkVersion = Build.VERSION.SDK_INT.toString(),
            clientBuildNumber = 314013,
        ),
        presence = Presence(status = "online", since = null, afk = false),
        clientState = ClientState(),
    )

internal fun resumePayload(token: String, sessionId: String, sequence: Int): Resume =
    Resume(token = token, sessionId = sessionId, seq = sequence)

internal fun heartbeatPayload(sequence: Int): Int? =
    sequence.takeUnless { it == 0 }

// Discord manages the online timer. A null since resets it.
internal fun normalizePresencePayload(presence: Presence): Presence =
    presence.copy(since = presence.since ?: 0L)

internal fun clearPresencePayload(): Presence =
    Presence(activities = emptyList(), since = 0L, status = "online", afk = false)

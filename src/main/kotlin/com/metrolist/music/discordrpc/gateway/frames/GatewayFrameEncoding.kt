package com.metrolist.music.discordrpc.gateway.frames

import com.metrolist.music.discordrpc.entities.OpCode
import com.metrolist.music.discordrpc.entities.Payload
import io.ktor.websocket.Frame
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.encodeToJsonElement

internal inline fun <reified T> encodeGatewayFrame(json: Json, op: OpCode, data: T?): Frame.Text {
    val payload = json.encodeToString(
        Payload(
            op = op,
            d = if (data != null) json.encodeToJsonElement(data) else null,
        ),
    )
    return Frame.Text(payload)
}

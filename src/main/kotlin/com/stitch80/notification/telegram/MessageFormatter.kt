package com.stitch80.notification.telegram

import org.apache.avro.generic.GenericRecord
import java.text.DecimalFormat
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * Formats signal events into Telegram-friendly messages.
 */
object MessageFormatter {

    private val priceFormat = DecimalFormat("#,##0.00")
    private val pctFormat = DecimalFormat("0.00")
    private val timeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm").withZone(ZoneOffset.UTC)

    /**
     * Formats a SignalEvent GenericRecord into a notification message.
     */
    fun formatSignal(record: GenericRecord): String {
        val signal = record["signal"].toString()
        val symbol = record["symbol"].toString()
        val interval = record["interval"].toString()
        val signalType = record["signalType"].toString()
        val closePrice = record["closePrice"] as Double
        val timestamp = record["timestamp"] as Long

        val emoji = if (signal == "BUY") "\uD83D\uDFE2" else "\uD83D\uDD34"  // 🟢 / 🔴
        val signalTypeFriendly = signalType.replace("_", " ")
            .lowercase()
            .replaceFirstChar { it.uppercase() }

        val sb = StringBuilder()
        sb.appendLine("$emoji $signal Signal — $symbol ($interval)")
        sb.appendLine()
        sb.appendLine("Type: $signalTypeFriendly")
        sb.appendLine("Price: \$${priceFormat.format(closePrice)}")

        // Stop-loss
        val slStrategy = record["slStrategy"]
        val slPrice = record["slPrice"]
        val slPct = record["slPct"]
        if (slStrategy != null && slStrategy.toString() != "NONE" && slPrice != null) {
            val slLabel = slStrategy.toString().replace("_", " ")
            sb.appendLine()
            sb.appendLine("Stop Loss: \$${priceFormat.format(slPrice as Double)} ($slLabel, -${pctFormat.format(slPct as Double)}%)")
        }

        // Take-profit levels
        val tp1 = record["tp1Price"]
        val tp2 = record["tp2Price"]
        val tp3 = record["tp3Price"]
        if (tp1 != null || tp2 != null || tp3 != null) {
            if (tp1 != null) sb.appendLine("TP1: \$${priceFormat.format(tp1 as Double)}")
            if (tp2 != null) sb.appendLine("TP2: \$${priceFormat.format(tp2 as Double)}")
            if (tp3 != null) sb.appendLine("TP3: \$${priceFormat.format(tp3 as Double)}")
        }

        sb.appendLine()
        sb.appendLine("\u23F0 ${timeFormat.format(Instant.ofEpochMilli(timestamp))} UTC")  // ⏰

        return sb.toString().trimEnd()
    }
}

package com.stitch80.notification.telegram

import org.apache.avro.generic.GenericRecord
import java.text.DecimalFormat
import java.text.DecimalFormatSymbols
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.Locale

/**
 * Formats signal events into Telegram-friendly messages.
 * Supports both Binance (crypto) and Hyperliquid (crypto + traditional assets).
 */
object MessageFormatter {

    // Fixed symbols, so that messages do not depend on the locale of the host
    private val numberSymbols = DecimalFormatSymbols.getInstance(Locale.US)
    private val priceFormat = DecimalFormat("#,##0.00", numberSymbols)
    private val smallPriceFormat = DecimalFormat("#,##0.0000", numberSymbols) // for forex (EUR ~1.15)
    private val pctFormat = DecimalFormat("0.00", numberSymbols)
    private val timeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm", Locale.US).withZone(ZoneOffset.UTC)

    /** Symbols that trade at low absolute prices where 4 decimals are needed. */
    private val SMALL_PRICE_SYMBOLS = setOf("EUR", "GBP", "JPY", "DXY", "COPPER", "NATGAS")

    /** Maps Hyperliquid coin symbols to human-readable asset names. */
    private val ASSET_NAMES = mapOf(
        "SP500" to "S&P 500",
        "XYZ100" to "Nasdaq 100",
        "SMALL2000" to "Russell 2000",
        "JP225" to "Nikkei 225",
        "GOLD" to "Gold",
        "SILVER" to "Silver",
        "CL" to "Crude Oil (WTI)",
        "BRENTOIL" to "Brent Oil",
        "NATGAS" to "Natural Gas",
        "COPPER" to "Copper",
        "EUR" to "EUR/USD",
        "GBP" to "GBP/USD",
        "JPY" to "USD/JPY",
        "DXY" to "US Dollar Index",
    )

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

        // Determine exchange and display name
        // A builder-dex symbol is "DEX:COIN"; assets are known by the coin
        val coin = symbol.substringAfter(':')
        val prefixed = coin != symbol
        val exchange = detectExchange(symbol)
        val assetName = ASSET_NAMES[coin]
        val displaySymbol = when {
            assetName == null -> symbol
            prefixed -> "$assetName ($symbol)"
            else -> assetName
        }

        // Choose price formatter based on asset
        val priceFmt = if (coin in SMALL_PRICE_SYMBOLS) smallPriceFormat else priceFormat

        val sb = StringBuilder()
        sb.appendLine("\uD83C\uDF0A $emoji $signal Signal — $displaySymbol ($interval)")  // 🌊
        sb.appendLine()
        sb.appendLine("Strategy: EMA Wave")
        if (exchange != null) sb.appendLine("Exchange: $exchange")
        sb.appendLine("Type: $signalTypeFriendly")
        sb.appendLine("Price: \$${priceFmt.format(closePrice)}")

        // Stop-loss
        val slStrategy = record["slStrategy"]
        val slPrice = record["slPrice"]
        val slPct = record["slPct"]
        if (slStrategy != null && slStrategy.toString() != "NONE" && slPrice != null) {
            val slLabel = slStrategy.toString().replace("_", " ")
            sb.appendLine()
            sb.appendLine("Stop Loss: \$${priceFmt.format(slPrice as Double)} ($slLabel, -${pctFormat.format(slPct as Double)}%)")
        }

        // Take-profit levels
        val tp1 = record["tp1Price"]
        val tp2 = record["tp2Price"]
        val tp3 = record["tp3Price"]
        if (tp1 != null || tp2 != null || tp3 != null) {
            if (tp1 != null) sb.appendLine("TP1: \$${priceFmt.format(tp1 as Double)}")
            if (tp2 != null) sb.appendLine("TP2: \$${priceFmt.format(tp2 as Double)}")
            if (tp3 != null) sb.appendLine("TP3: \$${priceFmt.format(tp3 as Double)}")
        }

        sb.appendLine()
        sb.appendLine("\u23F0 ${timeFormat.format(Instant.ofEpochMilli(timestamp))} UTC")  // ⏰

        return sb.toString().trimEnd() + "\n\n" + BotMessages.DISCLAIMER
    }

    /**
     * Detects which exchange the signal comes from based on the symbol.
     * The event carries no exchange, so it is derived: only Hyperliquid has builder-dex prefixes,
     * Binance symbols end with "USDT", and known coin names are Hyperliquid.
     */
    private fun detectExchange(symbol: String): String? = when {
        ':' in symbol -> "Hyperliquid"
        symbol.endsWith("USDT") -> "Binance"
        symbol in ASSET_NAMES -> "Hyperliquid"
        else -> null // Don't show exchange for unknown symbols
    }
}

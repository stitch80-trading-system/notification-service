package com.stitch80.notification.telegram

import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class MessageFormatterTest {

    /** The subset of the engine's SignalEvent schema that the formatter reads. */
    private val schema = SchemaBuilder.record("SignalEvent").fields()
        .requiredLong("timestamp")
        .requiredString("symbol")
        .requiredString("interval")
        .requiredString("signal")
        .requiredString("signalType")
        .requiredDouble("closePrice")
        .optionalString("slStrategy")
        .optionalDouble("slPrice")
        .optionalDouble("slPct")
        .optionalDouble("tp1Price")
        .optionalDouble("tp2Price")
        .optionalDouble("tp3Price")
        .endRecord()

    private fun signal(
        symbol: String = "BTCUSDT",
        direction: String = "BUY",
        closePrice: Double = 65000.5,
        extra: Map<String, Any> = emptyMap()
    ): GenericRecord = GenericData.Record(schema).apply {
        put("timestamp", 1_767_225_600_000L) // 2026-01-01 00:00 UTC
        put("symbol", symbol)
        put("interval", "4h")
        put("signal", direction)
        put("signalType", "EMA21_CONFLUENCE")
        put("closePrice", closePrice)
        extra.forEach { (key, value) -> put(key, value) }
    }

    private val stopLoss = mapOf<String, Any>("slStrategy" to "FIXED_PCT", "slPrice" to 63700.49, "slPct" to 2.0)

    private val takeProfits = mapOf<String, Any>("tp1Price" to 66000.0, "tp2Price" to 67000.0, "tp3Price" to 68000.0)

    private val disclaimerFooter = "\n\n" + BotMessages.DISCLAIMER

    @Test
    fun `every message variant ends with the disclaimer`() {
        val variants = listOf(
            signal(),
            signal(direction = "SELL"),
            signal(extra = stopLoss),
            signal(extra = takeProfits),
            signal(extra = stopLoss + takeProfits),
            signal(symbol = "GOLD"),
            signal(symbol = "UNKNOWN")
        )

        variants.forEach {
            assertThat(MessageFormatter.formatSignal(it)).endsWith(" UTC$disclaimerFooter")
        }
    }

    @Test
    fun `formats a Binance signal with stop loss and take profits`() {
        val message = MessageFormatter.formatSignal(signal(extra = stopLoss + takeProfits))

        assertThat(message).isEqualTo(
            """
            |🌊 🟢 BUY Signal — BTCUSDT (4h)
            |
            |Strategy: EMA Wave
            |Exchange: Binance
            |Type: Ema21 confluence
            |Price: ${'$'}65,000.50
            |
            |Stop Loss: ${'$'}63,700.49 (FIXED PCT, -2.00%)
            |TP1: ${'$'}66,000.00
            |TP2: ${'$'}67,000.00
            |TP3: ${'$'}68,000.00
            |
            |⏰ 2026-01-01 00:00 UTC
            """.trimMargin() + disclaimerFooter
        )
    }

    @Test
    fun `shows the asset display name and Hyperliquid for a known coin`() {
        val message = MessageFormatter.formatSignal(signal(symbol = "XYZ100", direction = "SELL"))

        assertThat(message)
            .contains("🔴 SELL Signal — Nasdaq 100 (4h)")
            .contains("Exchange: Hyperliquid")
    }

    @Test
    fun `uses four decimals for low-priced symbols`() {
        val message = MessageFormatter.formatSignal(signal(symbol = "EUR", closePrice = 1.1525))

        assertThat(message)
            .contains("Signal — EUR/USD (4h)")
            .contains("Price: ${'$'}1.1525")
    }

    @Test
    fun `omits exchange for unknown symbols and stop loss for strategy NONE`() {
        val message = MessageFormatter.formatSignal(
            signal(symbol = "UNKNOWN", extra = stopLoss + ("slStrategy" to "NONE"))
        )

        assertThat(message).doesNotContain("Exchange:", "Stop Loss:", "TP1:")
    }
}

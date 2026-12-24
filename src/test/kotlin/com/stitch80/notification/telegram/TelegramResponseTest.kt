package com.stitch80.notification.telegram

import com.github.kotlintelegrambot.bot
import com.stitch80.notification.config.TelegramConfig
import io.mockk.mockk
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.net.InetAddress
import java.net.ServerSocket
import kotlin.concurrent.thread

/** How failures raised by the real library, against a local socket, are classified. */
class TelegramResponseTest {

    private fun sendTo(port: Int): SendResult {
        val telegramBot = TelegramBot(TelegramConfig("unused", emptyList(), 1), mockk())
        telegramBot.sender = bot {
            token = "test"
            timeout = 0
            apiUrl = "http://127.0.0.1:$port/"
        }
        return telegramBot.sendSignalNotification(1, "signal")
    }

    private fun localSocket() = ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))

    @Test
    fun `a refused connection is retryable`() {
        val port = localSocket().use { it.localPort }

        assertThat(sendTo(port)).isInstanceOf(SendResult.Retryable::class.java)
    }

    @Test
    fun `a connection closed after the request was written is ambiguous`() {
        localSocket().use { server ->
            thread(isDaemon = true) {
                runCatching {
                    while (true) server.accept().use { it.getInputStream().read(ByteArray(4096)) }
                }
            }

            assertThat(sendTo(server.localPort)).isInstanceOf(SendResult.Ambiguous::class.java)
        }
    }
}

package com.stitch80.notification.telegram

import com.github.kotlintelegrambot.types.TelegramBotResult
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.io.IOException
import java.time.Duration
import javax.net.ssl.SSLHandshakeException
import javax.net.ssl.SSLException
import java.net.UnknownHostException
import java.net.SocketTimeoutException
import java.net.SocketException
import java.net.NoRouteToHostException
import java.net.ConnectException
import java.io.EOFException

class SendResultTest {

    private fun apiError(code: Int, description: String): SendResult =
        TelegramBotResult.Error.TelegramApi(code, description).toSendResult()

    @Test
    fun `a rejected request is permanent`() {
        assertThat(apiError(403, "Forbidden: bot was blocked by the user")).isInstanceOf(SendResult.Permanent::class.java)
        assertThat(apiError(400, "Bad Request: chat not found")).isInstanceOf(SendResult.Permanent::class.java)
    }

    @Test
    fun `rate limiting is retryable after the time Telegram asks for`() {
        val result = apiError(429, "Too Many Requests: retry after 7")

        assertThat((result as SendResult.Retryable).retryAfter).isEqualTo(Duration.ofSeconds(7))
    }

    @Test
    fun `server and network errors are retryable`() {
        val results = listOf(
            apiError(500, "Internal Server Error"),
            TelegramBotResult.Error.HttpError(502, "<html>Bad Gateway</html>").toSendResult(),
            TelegramBotResult.Error.Unknown(ConnectException("Connection refused")).toSendResult()
        )

        assertThat(results).allSatisfy { assertThat(it).isInstanceOf(SendResult.Retryable::class.java) }
    }

    @Test
    fun `a fault of the bot itself is not held against the user`() {
        val results = listOf(
            apiError(401, "Unauthorized"),
            apiError(404, "Not Found"),
            apiError(409, "Conflict"),
            TelegramBotResult.Error.HttpError(401, "").toSendResult()
        )

        assertThat(results).allSatisfy { assertThat(it).isInstanceOf(SendResult.ServiceFailure::class.java) }
    }

    @Test
    fun `flood control is retryable`() {
        assertThat(apiError(420, "Flood control: retry after 3"))
            .isEqualTo(SendResult.Retryable("420 Flood control: retry after 3", Duration.ofSeconds(3), rateLimited = true))
    }

    private fun thrown(exception: Exception): SendResult = TelegramBotResult.Error.Unknown(exception).toSendResult()

    @Test
    fun `failures before the request reaches Telegram are retryable`() {
        val results = listOf(
            thrown(ConnectException("Connection refused")),
            thrown(UnknownHostException("api.telegram.org")),
            thrown(NoRouteToHostException("No route to host")),
            thrown(SocketException("Network is unreachable")),
            thrown(SSLHandshakeException("handshake_failure")),
            thrown(SocketTimeoutException("Connect timed out"))
        )

        assertThat(results).allSatisfy { assertThat(it).isInstanceOf(SendResult.Retryable::class.java) }
    }

    @Test
    fun `failures that leave delivery unknown are ambiguous`() {
        val results = listOf(
            thrown(SocketTimeoutException("timeout")),
            thrown(SocketTimeoutException("Read timed out")),
            thrown(SocketException("Connection reset")),
            thrown(IOException("unexpected end of stream", EOFException())),
            thrown(SSLException("Connection reset")),
            thrown(IllegalStateException("anything else"))
        )

        assertThat(results).allSatisfy { assertThat(it).isInstanceOf(SendResult.Ambiguous::class.java) }
    }
}

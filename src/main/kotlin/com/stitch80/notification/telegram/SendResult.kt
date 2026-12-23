package com.stitch80.notification.telegram

import com.github.kotlintelegrambot.types.TelegramBotResult
import mu.KotlinLogging
import java.io.EOFException
import java.net.ConnectException
import java.net.NoRouteToHostException
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.time.Duration
import javax.net.ssl.SSLHandshakeException
import javax.net.ssl.SSLPeerUnverifiedException

private val logger = KotlinLogging.logger {}

/** Outcome of one attempt to send a message to Telegram. */
sealed interface SendResult {
    data object Delivered : SendResult

    /** Not delivered, and may succeed if sent again: Telegram was not reached, HTTP 5xx or HTTP 429. */
    data class Retryable(
        val reason: String,
        val retryAfter: Duration? = null,
        val rateLimited: Boolean = false
    ) : SendResult

    /** Sending the same message again cannot succeed, e.g. the user blocked the bot. */
    data class Permanent(val reason: String) : SendResult

    /** Telegram may or may not have accepted the message, so sending it again may duplicate it. */
    data class Ambiguous(val reason: String) : SendResult

    /** The bot cannot send to anyone until an operator acts, e.g. its token was rejected. */
    data class ServiceFailure(val reason: String) : SendResult
}

/**
 * The library's response type has no field for `parameters.retry_after`, so the wait time is read
 * from the text Telegram sends with it ("Too Many Requests: retry after 5", or the raw JSON body).
 */
private val RETRY_AFTER = Regex("""retry[ _]after\D{0,3}(\d+)""", RegexOption.IGNORE_CASE)

fun TelegramBotResult<*>.toSendResult(): SendResult = fold(
    { SendResult.Delivered },
    { error ->
        when (error) {
            is TelegramBotResult.Error.TelegramApi -> failure(error.errorCode, error.description)
            is TelegramBotResult.Error.HttpError -> failure(error.httpCode, error.description.orEmpty())
            is TelegramBotResult.Error.InvalidResponse ->
                if (error.httpCode in 200..299 && error.body?.ok != false) {
                    accepted("HTTP ${error.httpCode} without a result")
                } else {
                    failure(error.httpCode, error.httpStatusMessage.orEmpty())
                }
            is TelegramBotResult.Error.Unknown -> sendFailure(error.exception)
        }
    }
)

/**
 * Classifies an exception by what it says about delivery. Only the class name is kept: the message
 * can quote the request URL, which holds the bot token.
 */
fun sendFailure(e: Exception): SendResult {
    val name = e.javaClass.simpleName
    val message = e.message.orEmpty()
    return when {
        // Only the body of a 2xx response is converted, so these mean Telegram accepted the request
        // Matched by name: Gson is not a dependency of this project, only of the library
        e.javaClass.name.startsWith("com.google.gson.") -> accepted(name)
        e is EOFException && message.startsWith("End of input") -> accepted(name)

        // The request never left
        e is ConnectException || e is UnknownHostException || e is NoRouteToHostException ||
            e is SSLHandshakeException || e is SSLPeerUnverifiedException ||
            (e is SocketException && message.contains("unreachable")) ||
            (e is SocketTimeoutException && message.contains("connect", ignoreCase = true)) ->
            SendResult.Retryable(name)

        // Read timeout, connection lost after the request was written, or anything unforeseen
        else -> SendResult.Ambiguous(name)
    }
}

private fun accepted(reason: String): SendResult {
    logger.warn { "Telegram accepted the message but its reply was unreadable: $reason" }
    return SendResult.Delivered
}

private fun failure(code: Int, description: String): SendResult {
    val reason = "$code $description"
    return when (code) {
        // 401 and 404: the token is rejected or malformed; 409: the bot is in conflicting use
        401, 404, 409 -> SendResult.ServiceFailure(reason)
        // Flood control
        420, 429 -> {
            val retryAfter = RETRY_AFTER.find(description)?.groupValues?.get(1)?.toLongOrNull()
            SendResult.Retryable(reason, retryAfter?.let(Duration::ofSeconds), rateLimited = true)
        }
        // Any other 4xx rejects this message or this user, e.g. 400 chat not found, 403 bot blocked
        in 400..499 -> SendResult.Permanent(reason)
        in 500..599 -> SendResult.Retryable(reason)
        else -> SendResult.Ambiguous(reason)
    }
}

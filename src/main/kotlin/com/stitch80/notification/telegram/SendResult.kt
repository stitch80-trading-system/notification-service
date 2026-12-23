package com.stitch80.notification.telegram

import com.github.kotlintelegrambot.types.TelegramBotResult
import java.time.Duration

/** Outcome of one attempt to send a message to Telegram. */
sealed interface SendResult {
    data object Delivered : SendResult

    /** May succeed if sent again: network error, HTTP 5xx or HTTP 429. */
    data class Retryable(val reason: String, val retryAfter: Duration? = null) : SendResult

    /** Sending the same message again cannot succeed, e.g. the user blocked the bot. */
    data class Permanent(val reason: String) : SendResult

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
            is TelegramBotResult.Error.InvalidResponse -> failure(error.httpCode, error.httpStatusMessage.orEmpty())
            // The exception message is left out: it can quote the request URL, which holds the bot token
            is TelegramBotResult.Error.Unknown -> SendResult.Retryable(error.exception.javaClass.simpleName)
        }
    }
)

private fun failure(code: Int, description: String): SendResult {
    val reason = "$code $description"
    return when (code) {
        // 401 and 404: the token is rejected or malformed; 409: the bot is in conflicting use
        401, 404, 409 -> SendResult.ServiceFailure(reason)
        // Flood control
        420, 429 -> {
            val retryAfter = RETRY_AFTER.find(description)?.groupValues?.get(1)?.toLongOrNull()
            SendResult.Retryable(reason, retryAfter?.let(Duration::ofSeconds))
        }
        // Any other 4xx rejects this message or this user, e.g. 400 chat not found, 403 bot blocked
        in 400..499 -> SendResult.Permanent(reason)
        // 5xx, and an unreadable 2xx
        else -> SendResult.Retryable(reason)
    }
}

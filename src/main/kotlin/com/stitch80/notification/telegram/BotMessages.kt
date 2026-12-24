package com.stitch80.notification.telegram

/**
 * All user-facing message constants for the Telegram bot.
 *
 * Centralises text so that duplicates are eliminated (SonarQube)
 * and future localisation is straightforward.
 */
object BotMessages {

    // ── Disclaimer ──

    /** Closes every signal notification, /start reply and approval message. */
    const val DISCLAIMER = "Example project. Not financial advice. Do not trade on this."

    // ── Access control ──

    const val NOT_AUTHORIZED = "\u26D4 You are not authorized to perform this action."

    // ── /start ──

    const val ACCESS_SUBMITTED =
        "\uD83D\uDCE8 Your access request has been submitted.\n" +
                "An admin will review it shortly. You'll be notified once approved." +
                "\n\n$DISCLAIMER"

    const val ACCESS_PENDING = "\u23F3 Your access request is still pending admin approval.\n\n$DISCLAIMER"

    const val ALREADY_APPROVED =
        "\u2705 You are already approved and receiving signal notifications.\n\n$DISCLAIMER"

    const val REACTIVATED =
        "\u2705 Welcome back! You are now receiving signal notifications again.\n\n$DISCLAIMER"

    const val ACCESS_RESUBMITTED =
        "\uD83D\uDCE8 Your access request has been re-submitted.\n" +
                "An admin will review it shortly." +
                "\n\n$DISCLAIMER"

    // ── /stop ──

    const val NOT_SUBSCRIBED = "You are not currently subscribed to notifications."

    const val UNSUBSCRIBED =
        "\uD83D\uDD15 You have been unsubscribed from signal notifications.\n" +
                "Send /start to re-activate at any time (no re-approval needed)."

    // ── /status ──

    const val NOT_REGISTERED = "You haven't registered yet. Send /start to request access."

    // ── Admin notifications to users ──

    const val USER_APPROVED_NOTIFY =
        "\u2705 Your access has been approved! You will now receive trading signal notifications." +
                "\n\n$DISCLAIMER"

    const val USER_REJECTED_NOTIFY = "\u274C Your access request has been rejected."

    const val USER_REVOKED_NOTIFY =
        "\uD83D\uDEAB Your access to signal notifications has been revoked."

    // ── /users ──

    const val NO_USERS = "No registered users."

    // ── Command usage ──

    const val USAGE_APPROVE = "Usage: /approve <telegram_id>"
    const val USAGE_REJECT = "Usage: /reject <telegram_id>"
    const val USAGE_REVOKE = "Usage: /revoke <telegram_id>"

    // ── Parameterised messages ──

    fun userNotFound(targetId: Long) = "User $targetId not found."
    fun userApproved(targetId: Long) = "\u2705 User $targetId approved."
    fun userRejected(targetId: Long) = "\u274C User $targetId rejected."
    fun userRevoked(targetId: Long) = "\uD83D\uDEAB User $targetId access revoked."
    fun approvedInline(targetId: Long) = "\u2705 Approved user $targetId"
    fun rejectedInline(targetId: Long) = "\u274C Rejected user $targetId"
    fun usersHeader(count: Int) = "\uD83D\uDCCB Users ($count total):\n\n"

    fun accessRequestNotification(name: String, telegramId: Long, firstName: String?) =
        "\uD83D\uDD14 Access request\n\n" +
                "User: $name (ID: $telegramId)\n" +
                "Name: ${firstName ?: "\u2014"}"
}

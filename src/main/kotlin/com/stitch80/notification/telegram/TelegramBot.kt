package com.stitch80.notification.telegram

import com.github.kotlintelegrambot.Bot
import com.github.kotlintelegrambot.bot
import com.github.kotlintelegrambot.dispatch
import com.github.kotlintelegrambot.dispatcher.callbackQuery
import com.github.kotlintelegrambot.dispatcher.command
import com.github.kotlintelegrambot.entities.CallbackQuery
import com.github.kotlintelegrambot.entities.ChatId
import com.github.kotlintelegrambot.entities.InlineKeyboardMarkup
import com.github.kotlintelegrambot.entities.keyboard.InlineKeyboardButton
import com.stitch80.notification.config.TelegramConfig
import com.stitch80.notification.user.UserRepository
import com.stitch80.notification.user.UserStatus
import mu.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * The library sets the client's connect, read and write timeouts to this plus 10 s, each, and has
 * no overall call timeout.
 */
private const val SEND_TIMEOUT_SECONDS = 5

/**
 * Telegram bot handling user commands and admin approval flow.
 *
 * User commands:  /start, /stop, /status
 * Admin commands: /approve, /reject, /revoke, /users
 * Inline buttons: approve/reject on access requests
 */
class TelegramBot(
    private val config: TelegramConfig,
    private val userRepo: UserRepository,
    private val nanoTime: () -> Long = System::nanoTime
) {
    internal lateinit var bot: Bot

    /** Sends signals only: a bot of its own, so that long polling does not dictate its timeouts. */
    internal lateinit var sender: Bot

    private val throttle = ReplyThrottle(nanoTime)

    fun create(): TelegramBot {
        sender = bot {
            token = config.botToken
            timeout = SEND_TIMEOUT_SECONDS
        }
        bot = bot {
            token = config.botToken
            timeout = config.pollingTimeoutSeconds

            dispatch {
                command("start") {
                    handleStart(
                        message.chat.id, message.from?.id ?: return@command,
                        message.from?.username, message.from?.firstName
                    )
                }

                command("stop") {
                    handleStop(message.chat.id, message.from?.id ?: return@command)
                }

                command("status") {
                    handleStatus(message.chat.id, message.from?.id ?: return@command)
                }

                command("approve") {
                    withAdminTarget(message.chat.id, message.from?.id, args, BotMessages.USAGE_APPROVE, ::handleApprove)
                }

                command("reject") {
                    withAdminTarget(message.chat.id, message.from?.id, args, BotMessages.USAGE_REJECT, ::handleReject)
                }

                command("revoke") {
                    withAdminTarget(message.chat.id, message.from?.id, args, BotMessages.USAGE_REVOKE, ::handleRevoke)
                }

                command("users") {
                    val adminId = requireAdmin(message.chat.id, message.from?.id) ?: return@command
                    handleListUsers(message.chat.id, adminId)
                }

                callbackQuery("approve") {
                    dispatchAdminCallback(callbackQuery, "approve:", ::handleApproveCallback)
                }

                callbackQuery("reject") {
                    dispatchAdminCallback(callbackQuery, "reject:", ::handleRejectCallback)
                }
            }
        }
        return this
    }

    fun startPolling() {
        bot.startPolling()
        logger.info { "Telegram bot started polling" }
    }

    fun stopPolling() {
        bot.stopPolling()
        logger.info { "Telegram bot stopped polling" }
    }

    /**
     * Sends a signal notification to a specific user.
     * Called by the Kafka consumer for each approved user.
     */
    fun sendSignalNotification(telegramId: Long, message: String): SendResult = try {
        sender.sendMessage(chatId = ChatId.fromId(telegramId), text = message).toSendResult()
    } catch (e: Exception) {
        // The library lets some failures escape as exceptions, e.g. an error response with an empty body
        sendFailure(e)
    }

    // ── Admin Dispatch Helpers ──

    /**
     * Validates admin identity and parses the target Telegram ID from command args.
     * Sends appropriate error messages on failure.
     */
    private fun withAdminTarget(
        chatId: Long,
        fromId: Long?,
        args: List<String>,
        usageMessage: String,
        handler: (chatId: Long, targetId: Long, adminId: Long) -> Unit
    ) {
        val adminId = requireAdmin(chatId, fromId) ?: return
        val targetId = args.firstOrNull()?.toLongOrNull()
        if (targetId == null) {
            sendMessage(chatId, usageMessage)
            return
        }
        handler(chatId, targetId, adminId)
    }

    /**
     * Validates that the sender is an admin. Returns the admin ID or null.
     */
    private fun requireAdmin(chatId: Long, fromId: Long?): Long? {
        val adminId = fromId ?: return null
        if (!config.isAdmin(adminId)) {
            if (accepts(adminId)) sendMessage(chatId, BotMessages.NOT_AUTHORIZED)
            return null
        }
        return adminId
    }

    /**
     * Dispatches an admin callback query: validates admin, parses target ID,
     * and delegates to the handler.
     */
    private fun dispatchAdminCallback(
        callbackQuery: CallbackQuery,
        prefix: String,
        handler: (chatId: Long, messageId: Long, targetId: Long, adminId: Long) -> Unit
    ) {
        val adminId = callbackQuery.from.id
        if (!config.isAdmin(adminId)) return
        val targetId = callbackQuery.data.removePrefix(prefix).toLongOrNull() ?: return
        val chatId = callbackQuery.message?.chat?.id ?: return
        val messageId = callbackQuery.message?.messageId ?: return
        handler(chatId, messageId, targetId, adminId)
    }

    // ── Command Handlers ──

    internal fun handleStart(chatId: Long, telegramId: Long, username: String?, firstName: String?) {
        if (!accepts(telegramId)) return
        val user = userRepo.findByTelegramId(telegramId)
        if (user == null) {
            // New user — create as PENDING and notify admins
            userRepo.createUser(telegramId, username, firstName)
            sendMessage(chatId, BotMessages.ACCESS_SUBMITTED)
            notifyAdminsOfAccessRequest(telegramId, username, firstName)
            logger.info { "New access request from $telegramId (@$username)" }
            return
        }

        when (user.status) {
            UserStatus.PENDING -> sendMessage(chatId, BotMessages.ACCESS_PENDING)
            UserStatus.APPROVED -> sendMessage(chatId, BotMessages.ALREADY_APPROVED)

            UserStatus.UNSUBSCRIBED -> {
                // Re-activate without requiring admin approval
                userRepo.updateStatus(telegramId, UserStatus.APPROVED)
                sendMessage(chatId, BotMessages.REACTIVATED)
                logger.info { "User $telegramId re-activated from UNSUBSCRIBED" }
            }

            UserStatus.REJECTED, UserStatus.REVOKED -> {
                // Re-apply — requires admin approval again
                userRepo.updateStatus(telegramId, UserStatus.PENDING)
                sendMessage(chatId, BotMessages.ACCESS_RESUBMITTED)
                notifyAdminsOfAccessRequest(telegramId, username, firstName)
                logger.info { "User $telegramId re-applied from ${user.status}" }
            }
        }
    }

    internal fun handleStop(chatId: Long, telegramId: Long) {
        if (!accepts(telegramId)) return
        val user = userRepo.findByTelegramId(telegramId)
        if (user == null || user.status != UserStatus.APPROVED) {
            sendMessage(chatId, BotMessages.NOT_SUBSCRIBED)
            return
        }
        userRepo.updateStatus(telegramId, UserStatus.UNSUBSCRIBED)
        sendMessage(chatId, BotMessages.UNSUBSCRIBED)
        logger.info { "User $telegramId unsubscribed" }
    }

    internal fun handleStatus(chatId: Long, telegramId: Long) {
        if (!accepts(telegramId)) return
        val user = userRepo.findByTelegramId(telegramId)
        if (user == null) {
            sendMessage(chatId, BotMessages.NOT_REGISTERED)
            return
        }
        val statusEmoji = when (user.status) {
            UserStatus.PENDING -> "\u23F3"       // ⏳
            UserStatus.APPROVED -> "\u2705"      // ✅
            UserStatus.REJECTED -> "\u274C"      // ❌
            UserStatus.UNSUBSCRIBED -> "\uD83D\uDD15"  // 🔕
            UserStatus.REVOKED -> "\uD83D\uDEAB"       // 🚫
        }
        sendMessage(chatId, "$statusEmoji Your status: ${user.status}")
    }

    private fun handleApprove(chatId: Long, targetId: Long, adminId: Long) {
        val user = userRepo.findByTelegramId(targetId)
        if (user == null) {
            sendMessage(chatId, BotMessages.userNotFound(targetId))
            return
        }
        userRepo.updateStatus(targetId, UserStatus.APPROVED, adminId)
        sendMessage(chatId, BotMessages.userApproved(targetId))
        sendMessage(targetId, BotMessages.USER_APPROVED_NOTIFY)
        logger.info { "Admin $adminId approved user $targetId" }
    }

    private fun handleReject(chatId: Long, targetId: Long, adminId: Long) {
        val user = userRepo.findByTelegramId(targetId)
        if (user == null) {
            sendMessage(chatId, BotMessages.userNotFound(targetId))
            return
        }
        userRepo.updateStatus(targetId, UserStatus.REJECTED, adminId)
        sendMessage(chatId, BotMessages.userRejected(targetId))
        sendMessage(targetId, BotMessages.USER_REJECTED_NOTIFY)
        logger.info { "Admin $adminId rejected user $targetId" }
    }

    private fun handleRevoke(chatId: Long, targetId: Long, adminId: Long) {
        val user = userRepo.findByTelegramId(targetId)
        if (user == null) {
            sendMessage(chatId, BotMessages.userNotFound(targetId))
            return
        }
        userRepo.updateStatus(targetId, UserStatus.REVOKED, adminId)
        sendMessage(chatId, BotMessages.userRevoked(targetId))
        sendMessage(targetId, BotMessages.USER_REVOKED_NOTIFY)
        logger.info { "Admin $adminId revoked user $targetId" }
    }

    private fun handleListUsers(chatId: Long, adminId: Long) {
        val users = userRepo.findAll()
        if (users.isEmpty()) {
            sendMessage(chatId, BotMessages.NO_USERS)
            return
        }

        val grouped = users.groupBy { it.status }
        val sb = StringBuilder(BotMessages.usersHeader(users.size))

        for (status in UserStatus.entries) {
            val statusUsers = grouped[status] ?: continue
            sb.appendLine("${status.name} (${statusUsers.size}):")
            for (u in statusUsers) {
                val name = u.username?.let { "@$it" } ?: u.firstName ?: "unknown"
                sb.appendLine("  \u2022 $name (${u.telegramId})")
            }
            sb.appendLine()
        }

        sendMessage(chatId, sb.toString().trimEnd())
    }

    // ── Inline Keyboard Callbacks ──

    private fun handleApproveCallback(chatId: Long, messageId: Long, targetId: Long, adminId: Long) {
        userRepo.updateStatus(targetId, UserStatus.APPROVED, adminId)
        sendMessage(targetId, BotMessages.USER_APPROVED_NOTIFY)

        // Edit the admin message to show the decision
        bot.editMessageText(
            chatId = ChatId.fromId(chatId),
            messageId = messageId,
            text = BotMessages.approvedInline(targetId)
        )
        logger.info { "Admin $adminId approved user $targetId via inline button" }
    }

    private fun handleRejectCallback(chatId: Long, messageId: Long, targetId: Long, adminId: Long) {
        userRepo.updateStatus(targetId, UserStatus.REJECTED, adminId)
        sendMessage(targetId, BotMessages.USER_REJECTED_NOTIFY)

        bot.editMessageText(
            chatId = ChatId.fromId(chatId),
            messageId = messageId,
            text = BotMessages.rejectedInline(targetId)
        )
        logger.info { "Admin $adminId rejected user $targetId via inline button" }
    }

    // ── Notification Helpers ──

    private fun notifyAdminsOfAccessRequest(telegramId: Long, username: String?, firstName: String?) {
        val name = username?.let { "@$it" } ?: firstName ?: "unknown"
        val text = BotMessages.accessRequestNotification(name, telegramId, firstName)

        val keyboard = InlineKeyboardMarkup.create(
            listOf(
                InlineKeyboardButton.CallbackData("\u2705 Approve", "approve:$telegramId"),
                InlineKeyboardButton.CallbackData("\u274C Reject", "reject:$telegramId")
            )
        )

        for (adminId in config.adminIds) {
            bot.sendMessage(
                chatId = ChatId.fromId(adminId),
                text = text,
                replyMarkup = keyboard
            )
        }
    }

    /**
     * A user other than an admin is served at most one command a second. The others are ignored
     * whole, without a change of state, so the last reply a user saw always matches their state.
     */
    private fun accepts(userId: Long): Boolean = config.isAdmin(userId) || throttle.allow(userId)

    private fun sendMessage(chatId: Long, text: String) {
        try {
            bot.sendMessage(chatId = ChatId.fromId(chatId), text = text)
        } catch (e: Exception) {
            logger.error(e) { "Failed to send Telegram message to $chatId" }
        }
    }
}

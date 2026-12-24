package com.stitch80.notification.telegram

import com.github.kotlintelegrambot.Bot
import com.github.kotlintelegrambot.entities.ChatId
import com.stitch80.notification.config.TelegramConfig
import com.stitch80.notification.user.UserRepository
import com.stitch80.notification.user.User
import com.stitch80.notification.user.UserStatus
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

private const val ADMIN = 99L

class ReplyThrottleTest {

    private var now = 0L
    private val api = mockk<Bot>(relaxed = true)
    private val userRepo = mockk<UserRepository> { every { findByTelegramId(any()) } returns null }
    private val telegramBot =
        TelegramBot(TelegramConfig("unused", listOf(ADMIN), 1), userRepo) { now }.also { it.bot = api }

    private fun repliesTo(chat: Long, count: Int) =
        verify(exactly = count) { api.sendMessage(chatId = ChatId.fromId(chat), text = any()) }

    @Test
    fun `a user gets at most one command reply per second`() {
        repeat(5) { telegramBot.handleStatus(1, 1) }
        telegramBot.handleStop(1, 1)
        telegramBot.handleStatus(2, 2)

        repliesTo(1, 1)
        repliesTo(2, 1)

        now += Duration.ofSeconds(1).toNanos()
        telegramBot.handleStatus(1, 1)

        repliesTo(1, 2)
    }

    /** Keeps the status of one user, as the database would. */
    private fun subscriber(id: Long, initial: UserStatus): () -> UserStatus {
        var status = initial
        every { userRepo.findByTelegramId(id) } answers { User(1, id, null, null, status, Instant.EPOCH) }
        every { userRepo.updateStatus(id, any(), any()) } answers { status = secondArg() }
        return { status }
    }

    @Test
    fun `a command sent within a second of the previous one is ignored entirely`() {
        val status = subscriber(1, UserStatus.UNSUBSCRIBED)

        telegramBot.handleStart(1, 1, null, null)
        telegramBot.handleStop(1, 1)

        assertThat(status()).isEqualTo(UserStatus.APPROVED)
        repliesTo(1, 1)

        now += Duration.ofSeconds(1).toNanos()
        telegramBot.handleStop(1, 1)

        assertThat(status()).isEqualTo(UserStatus.UNSUBSCRIBED)
        repliesTo(1, 2)
    }

    @Test
    fun `every command of an admin takes effect and is answered`() {
        val status = subscriber(ADMIN, UserStatus.UNSUBSCRIBED)

        repeat(2) {
            telegramBot.handleStart(ADMIN, ADMIN, null, null)
            telegramBot.handleStop(ADMIN, ADMIN)
        }

        assertThat(status()).isEqualTo(UserStatus.UNSUBSCRIBED)
        repliesTo(ADMIN, 4)
    }

    @Test
    fun `only the most recently seen users are remembered`() {
        val throttle = ReplyThrottle({ now }, capacity = 2)

        listOf(1L, 2L, 3L).forEach { assertThat(throttle.allow(it)).isTrue() }

        assertThat(throttle.allow(3)).isFalse()
        assertThat(throttle.allow(1)).isTrue()
    }
}

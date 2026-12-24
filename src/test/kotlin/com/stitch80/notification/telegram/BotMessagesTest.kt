package com.stitch80.notification.telegram

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class BotMessagesTest {

    @Test
    fun `start replies and the approval message end with the disclaimer`() {
        val messages = listOf(
            BotMessages.ACCESS_SUBMITTED,
            BotMessages.ACCESS_PENDING,
            BotMessages.ALREADY_APPROVED,
            BotMessages.REACTIVATED,
            BotMessages.ACCESS_RESUBMITTED,
            BotMessages.USER_APPROVED_NOTIFY
        )

        assertThat(messages).allSatisfy {
            assertThat(it).endsWith("\n\n" + BotMessages.DISCLAIMER)
        }
    }
}

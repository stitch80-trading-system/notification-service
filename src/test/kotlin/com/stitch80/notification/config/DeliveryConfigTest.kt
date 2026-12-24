package com.stitch80.notification.config

import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Duration

class DeliveryConfigTest {

    private fun assertRejected(maxAttempts: Int, initialBackoffMs: Long) {
        assertThatThrownBy { DeliveryConfig(maxAttempts, Duration.ofMillis(initialBackoffMs)) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `rejects fewer than one attempt`() = assertRejected(0, 1000)

    @Test
    fun `rejects fewer than one deferral`() {
        assertThatThrownBy { DeliveryConfig(maxDeferrals = 0) }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `rejects a negative backoff`() = assertRejected(3, -1)

    @Test
    fun `rejects delays that would not fit in a poll batch`() = assertRejected(10, 1000)
}

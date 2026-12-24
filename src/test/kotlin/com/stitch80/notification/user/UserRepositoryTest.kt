package com.stitch80.notification.user

import com.stitch80.notification.config.DatabaseConfig
import io.mockk.every
import io.mockk.mockk
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.Driver
import java.sql.DriverManager
import java.util.Properties

class UserRepositoryTest {

    @Test
    fun `a later success replaces a FAILED log row and a SENT row is never overwritten`() {
        val statements = mutableListOf<String>()
        val connection = mockk<Connection>(relaxed = true)
        every { connection.prepareStatement(capture(statements)) } returns mockk(relaxed = true)
        val driver = object : Driver by mockk<Driver>() {
            override fun acceptsURL(url: String) = true
            override fun connect(url: String, info: Properties) = connection
        }
        DriverManager.registerDriver(driver)

        try {
            UserRepository(DatabaseConfig("jdbc:recording:", "user", "password", 1)).use {
                it.logNotification("e1", 1, "BTCUSDT", "BUY", "SENT")
            }
        } finally {
            DriverManager.deregisterDriver(driver)
        }

        assertThat(statements.single().replace(Regex("\\s+"), " "))
            .contains("ON CONFLICT (event_id, user_id) DO UPDATE SET status = EXCLUDED.status")
            .contains("WHERE notification_log.status <> 'SENT'")
    }
}

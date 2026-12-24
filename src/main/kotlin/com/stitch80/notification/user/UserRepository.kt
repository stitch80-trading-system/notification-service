package com.stitch80.notification.user

import com.stitch80.notification.config.DatabaseConfig
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import mu.KotlinLogging
import java.sql.ResultSet
import java.time.Instant

private val logger = KotlinLogging.logger {}

/**
 * User data model matching the notification_users table.
 */
data class User(
    val id: Long,
    val telegramId: Long,
    val username: String?,
    val firstName: String?,
    val status: UserStatus,
    val createdAt: Instant
)

/**
 * Plain JDBC repository backed by HikariCP connection pool.
 * Provides user management and notification dedup operations.
 */
class UserRepository(config: DatabaseConfig) : AutoCloseable {

    val dataSource: HikariDataSource

    init {
        val hikariConfig = HikariConfig().apply {
            jdbcUrl = config.url
            username = config.username
            password = config.password
            maximumPoolSize = config.maxPoolSize
            poolName = "notification-pool"
            // Validate connections before borrowing
            connectionTestQuery = "SELECT 1"
        }
        dataSource = HikariDataSource(hikariConfig)
        logger.info { "Database connection pool initialized — ${config.url}" }
    }

    fun findByTelegramId(telegramId: Long): User? {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "SELECT id, telegram_id, username, first_name, status, created_at FROM notification_users WHERE telegram_id = ?"
            ).use { stmt ->
                stmt.setLong(1, telegramId)
                stmt.executeQuery().use { rs ->
                    return if (rs.next()) rs.toUser() else null
                }
            }
        }
    }

    fun findAllByStatus(status: UserStatus): List<User> {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "SELECT id, telegram_id, username, first_name, status, created_at FROM notification_users WHERE status = ?"
            ).use { stmt ->
                stmt.setString(1, status.name)
                stmt.executeQuery().use { rs ->
                    val users = mutableListOf<User>()
                    while (rs.next()) users.add(rs.toUser())
                    return users
                }
            }
        }
    }

    fun findAll(): List<User> {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "SELECT id, telegram_id, username, first_name, status, created_at FROM notification_users ORDER BY created_at"
            ).use { stmt ->
                stmt.executeQuery().use { rs ->
                    val users = mutableListOf<User>()
                    while (rs.next()) users.add(rs.toUser())
                    return users
                }
            }
        }
    }

    fun createUser(telegramId: Long, username: String?, firstName: String?): User {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO notification_users (telegram_id, username, first_name, status, status_changed_at, created_at)
                   VALUES (?, ?, ?, ?, now(), now())
                   RETURNING id, telegram_id, username, first_name, status, created_at"""
            ).use { stmt ->
                stmt.setLong(1, telegramId)
                stmt.setString(2, username)
                stmt.setString(3, firstName)
                stmt.setString(4, UserStatus.PENDING.name)
                stmt.executeQuery().use { rs ->
                    rs.next()
                    return rs.toUser()
                }
            }
        }
    }

    fun updateStatus(telegramId: Long, newStatus: UserStatus, changedBy: Long? = null) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """UPDATE notification_users
                   SET status = ?, status_changed_at = now(), status_changed_by = ?
                   WHERE telegram_id = ?"""
            ).use { stmt ->
                stmt.setString(1, newStatus.name)
                if (changedBy != null) stmt.setLong(2, changedBy) else stmt.setNull(2, java.sql.Types.BIGINT)
                stmt.setLong(3, telegramId)
                val updated = stmt.executeUpdate()
                if (updated > 0) {
                    logger.info { "User $telegramId status changed to $newStatus" }
                } else {
                    logger.warn { "No user found with telegram_id=$telegramId for status update" }
                }
            }
        }
    }

    /**
     * Records the outcome of a delivery. There is one row per (event, user): a later attempt updates
     * a FAILED row, and a SENT row is final.
     */
    fun logNotification(eventId: String, userId: Long, symbol: String, signal: String, status: String) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO notification_log (event_id, user_id, symbol, signal, status, sent_at)
                   VALUES (?, ?, ?, ?, ?, now())
                   ON CONFLICT (event_id, user_id)
                   DO UPDATE SET status = EXCLUDED.status, sent_at = EXCLUDED.sent_at
                   WHERE notification_log.status <> 'SENT'"""
            ).use { stmt ->
                stmt.setString(1, eventId)
                stmt.setLong(2, userId)
                stmt.setString(3, symbol)
                stmt.setString(4, signal)
                stmt.setString(5, status)
                stmt.executeUpdate()
            }
        }
    }

    fun isNotificationSent(eventId: String, userId: Long): Boolean {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "SELECT 1 FROM notification_log WHERE event_id = ? AND user_id = ? AND status = 'SENT'"
            ).use { stmt ->
                stmt.setString(1, eventId)
                stmt.setLong(2, userId)
                stmt.executeQuery().use { rs ->
                    return rs.next()
                }
            }
        }
    }

    /**
     * Simple connectivity check for the health endpoint.
     */
    fun isHealthy(): Boolean {
        return try {
            dataSource.connection.use { conn ->
                conn.prepareStatement("SELECT 1").use { it.executeQuery().next() }
            }
        } catch (e: Exception) {
            logger.warn(e) { "Database health check failed" }
            false
        }
    }

    override fun close() {
        dataSource.close()
        logger.info { "Database connection pool closed" }
    }

    private fun ResultSet.toUser() = User(
        id = getLong("id"),
        telegramId = getLong("telegram_id"),
        username = getString("username"),
        firstName = getString("first_name"),
        status = UserStatus.valueOf(getString("status")),
        createdAt = getTimestamp("created_at").toInstant()
    )
}

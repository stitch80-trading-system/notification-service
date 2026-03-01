package com.stitch80.notification.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class AppConfig(
    val kafka: KafkaConfig,
    val database: DatabaseConfig,
    val telegram: TelegramConfig,
    val health: HealthConfig,
    val metrics: MetricsConfig
) {
    companion object {
        fun load(): AppConfig {
            val config = ConfigFactory.load().getConfig("app")
            return AppConfig(
                kafka = KafkaConfig.from(config.getConfig("kafka")),
                database = DatabaseConfig.from(config.getConfig("database")),
                telegram = TelegramConfig.from(config.getConfig("telegram")),
                health = HealthConfig.from(config.getConfig("health")),
                metrics = MetricsConfig.from(config.getConfig("metrics"))
            )
        }
    }
}

data class KafkaConfig(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val signalsTopic: String,
    val consumerGroup: String
) {
    companion object {
        fun from(config: Config) = KafkaConfig(
            bootstrapServers = config.getString("bootstrap-servers"),
            schemaRegistryUrl = config.getString("schema-registry-url"),
            signalsTopic = config.getString("signals-topic"),
            consumerGroup = config.getString("consumer-group")
        )
    }
}

data class DatabaseConfig(
    val url: String,
    val username: String,
    val password: String,
    val maxPoolSize: Int
) {
    companion object {
        fun from(config: Config) = DatabaseConfig(
            url = config.getString("url"),
            username = config.getString("username"),
            password = config.getString("password"),
            maxPoolSize = config.getInt("max-pool-size")
        )
    }
}

data class TelegramConfig(
    val botToken: String,
    val adminIds: List<Long>,
    val pollingTimeoutSeconds: Int
) {
    fun isAdmin(telegramId: Long): Boolean = adminIds.contains(telegramId)

    companion object {
        private const val ADMIN_IDS_KEY = "admin-ids"

        fun from(config: Config): TelegramConfig {
            val adminIds = if (config.hasPath(ADMIN_IDS_KEY)) {
                try {
                    config.getLongList(ADMIN_IDS_KEY)
                } catch (_: Exception) {
                    // Support comma-separated string from env var: "123,456"
                    val raw = config.getString(ADMIN_IDS_KEY)
                    if (raw.isBlank()) emptyList()
                    else raw.split(",").map { it.trim().toLong() }
                }
            } else {
                emptyList()
            }

            return TelegramConfig(
                botToken = config.getString("bot-token"),
                adminIds = adminIds,
                pollingTimeoutSeconds = config.getInt("polling-timeout-seconds")
            )
        }
    }
}

data class HealthConfig(val port: Int) {
    companion object {
        fun from(config: Config) = HealthConfig(port = config.getInt("port"))
    }
}

data class MetricsConfig(val enabled: Boolean, val port: Int) {
    companion object {
        fun from(config: Config) = MetricsConfig(
            enabled = config.getBoolean("enabled"),
            port = config.getInt("port")
        )
    }
}

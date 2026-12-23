package com.stitch80.notification

import com.stitch80.notification.config.AppConfig
import com.stitch80.notification.health.HealthServer
import com.stitch80.notification.kafka.SignalConsumer
import com.stitch80.notification.metrics.MetricsServer
import com.stitch80.notification.telegram.TelegramBot
import com.stitch80.notification.user.UserRepository
import mu.KotlinLogging
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

fun main() {
    logger.info { "Starting notification-service..." }

    val config = AppConfig.load()
    logger.info { "Configuration loaded." }
    logger.info { "Kafka: ${config.kafka.bootstrapServers}, topic: ${config.kafka.signalsTopic}" }
    logger.info { "Database: ${config.database.url}" }
    logger.info { "Telegram admin IDs: ${config.telegram.adminIds}" }

    // Database
    val userRepo = UserRepository(config.database)

    // Metrics
    val metricsServer = MetricsServer(config.metrics)
    metricsServer.start()

    // Telegram bot
    val telegramBot = TelegramBot(config.telegram, userRepo).create()

    // Kafka consumer
    val signalConsumer = SignalConsumer(config.kafka, userRepo, telegramBot, metricsServer, config.delivery)

    // Health server (needs references to consumer and repo for health checks)
    val healthServer = HealthServer(config.health, userRepo, signalConsumer)

    // Shutdown hook
    val latch = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info { "Shutdown signal received..." }
        signalConsumer.close()
        telegramBot.stopPolling()
        healthServer.stop()
        metricsServer.stop()
        userRepo.close()
        logger.info { "Shutdown complete." }
        latch.countDown()
    })

    // Start Telegram bot polling (non-blocking, runs on library threads)
    telegramBot.startPolling()

    // Start health server
    healthServer.start()

    // Start Kafka consumer (blocks on this thread)
    logger.info { "notification-service is running." }
    Thread {
        signalConsumer.start()
    }.apply {
        name = "signal-consumer"
        isDaemon = false
        start()
    }

    latch.await()
}

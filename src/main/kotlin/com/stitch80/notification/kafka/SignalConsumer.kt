package com.stitch80.notification.kafka

import com.stitch80.notification.config.KafkaConfig
import com.stitch80.notification.metrics.MetricsServer
import com.stitch80.notification.telegram.TelegramBot
import com.stitch80.notification.user.UserRepository
import com.stitch80.notification.user.UserStatus
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicBoolean

private val logger = KotlinLogging.logger {}

/**
 * Kafka consumer for the signals topic.
 *
 * Polls for SignalEvent records and fans out notifications to all APPROVED users
 * via the Telegram bot. Uses manual offset commit after all deliveries complete
 * per poll batch (at-least-once + dedup via notification_log).
 */
class SignalConsumer(
    private val config: KafkaConfig,
    private val userRepo: UserRepository,
    private val telegramBot: TelegramBot,
    private val metrics: MetricsServer?,
    private val createConsumer: (Properties) -> Consumer<String, GenericRecord> = { KafkaConsumer(it) }
) : AutoCloseable {

    private val running = AtomicBoolean(false)
    private lateinit var consumer: Consumer<String, GenericRecord>

    /** Written by the polling thread only; KafkaConsumer must not be called from other threads. */
    @Volatile
    private var assigned = false

    private fun buildConsumer(): Consumer<String, GenericRecord> {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, config.consumerGroup)
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer::class.java.name)
            put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, config.schemaRegistryUrl)
            put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, false)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
            put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10)
        }
        return createConsumer(props)
    }

    /**
     * Starts the consumer loop. Blocks the calling thread until [close] is called.
     */
    fun start() {
        consumer = buildConsumer()
        consumer.subscribe(listOf(config.signalsTopic))
        running.set(true)
        logger.info { "Signal consumer started — topic: ${config.signalsTopic}, group: ${config.consumerGroup}" }

        try {
            while (running.get()) {
                val records = consumer.poll(Duration.ofMillis(1000))
                assigned = consumer.assignment().isNotEmpty()
                if (records.isEmpty) continue

                for (record in records) {
                    try {
                        processSignal(record.value())
                    } catch (e: Exception) {
                        logger.error(e) { "Error processing signal record at offset ${record.offset()}" }
                    }
                }

                consumer.commitSync()
            }
        } catch (e: Exception) {
            if (running.get()) {
                logger.error(e) { "Signal consumer encountered an error" }
            }
        } finally {
            assigned = false
            consumer.close()
            logger.info { "Signal consumer closed" }
        }
    }

    private fun processSignal(record: GenericRecord) {
        val eventId = record["eventId"].toString()
        val symbol = record["symbol"].toString()
        val signal = record["signal"].toString()
        val signalTimestamp = record["timestamp"] as Long
        val signalSource = record["signalSource"]?.toString() ?: "UNKNOWN"

        logger.info { "Received signal: $signal for $symbol (source=$signalSource, eventId=$eventId)" }
        metrics?.signalsReceived?.increment()

        val approvedUsers = userRepo.findAllByStatus(UserStatus.APPROVED)
        if (approvedUsers.isEmpty()) {
            logger.debug { "No approved users to notify for signal $eventId" }
            return
        }

        for (user in approvedUsers) {
            // Dedup check — skip if already sent
            if (userRepo.isNotificationSent(eventId, user.id)) {
                logger.debug { "Skipping duplicate notification: eventId=$eventId, userId=${user.id}" }
                continue
            }

            try {
                telegramBot.sendSignalNotification(user.telegramId, record)
                userRepo.logNotification(eventId, user.id, symbol, signal, "SENT")
                metrics?.notificationsSent?.increment()

                // Track delivery latency
                val latencyMs = System.currentTimeMillis() - signalTimestamp
                metrics?.deliveryLatency?.record(Duration.ofMillis(latencyMs))

                logger.debug { "Notification sent to ${user.telegramId} for signal $eventId" }
            } catch (e: Exception) {
                userRepo.logNotification(eventId, user.id, symbol, signal, "FAILED")
                metrics?.notificationsFailed?.increment()
                logger.error(e) { "Failed to send notification to ${user.telegramId} for signal $eventId" }
            }
        }
    }

    /**
     * Returns true if the consumer has been assigned partitions.
     */
    fun hasAssignment(): Boolean = running.get() && assigned

    override fun close() {
        running.set(false)
        logger.info { "Signal consumer shutdown requested" }
    }
}

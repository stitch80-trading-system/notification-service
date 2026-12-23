package com.stitch80.notification.kafka

import com.stitch80.notification.config.DeliveryConfig
import com.stitch80.notification.config.KafkaConfig
import com.stitch80.notification.metrics.MetricsServer
import com.stitch80.notification.telegram.MessageFormatter
import com.stitch80.notification.telegram.SendResult
import com.stitch80.notification.telegram.TelegramBot
import com.stitch80.notification.user.UserRepository
import com.stitch80.notification.user.UserStatus
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.CommitFailedException
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RebalanceInProgressException
import org.apache.kafka.common.errors.RecordDeserializationException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.StringDeserializer
import java.nio.BufferUnderflowException
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicBoolean

private val logger = KotlinLogging.logger {}

/** Schema Registry error code. */
private const val SCHEMA_NOT_FOUND = 40403

/** Wait before polling again after a record could not be processed. */
private val REDELIVERY_PAUSE: Duration = Duration.ofSeconds(5)

/** Longest wait before polling again after a batch was deferred. */
private val MAX_DEFERRAL_PAUSE: Duration = Duration.ofSeconds(60)

/**
 * No send or retry delay starts later than this after its batch began; what is left is redelivered.
 *
 * Worst case between two polls, against a max.poll.interval.ms of 300 s: these 60 s, one attempt
 * started just before the deadline (15 s each to connect, write and read: 45 s), a commit that
 * blocks for the client's default timeout (60 s) and the pause after a deferral (60 s), about
 * 225 s. These do not all occur on one path. Database queries that are slow but succeed are not
 * bounded, and an attempt has no overall time limit, so one that tries several addresses, or
 * receives a response in small pieces, can take longer than 45 s.
 */
private val BATCH_DEADLINE: Duration = Duration.ofSeconds(60)

/**
 * Kafka consumer for the signals topic.
 *
 * Polls for SignalEvent records and fans out notifications to all APPROVED users
 * via the Telegram bot. Offsets are committed manually, only up to the first record that could
 * not be processed, which is then redelivered (at-least-once + dedup via notification_log).
 */
class SignalConsumer(
    private val config: KafkaConfig,
    private val userRepo: UserRepository,
    private val telegramBot: TelegramBot,
    private val metrics: MetricsServer?,
    private val delivery: DeliveryConfig = DeliveryConfig(),
    private val pause: (Duration) -> Unit = { Thread.sleep(it.toMillis()) },
    private val nanoTime: () -> Long = System::nanoTime,
    private val createConsumer: (Properties) -> Consumer<String, GenericRecord> = { KafkaConsumer(it) }
) : AutoCloseable {

    private val running = AtomicBoolean(false)

    /**
     * Outcomes that a redelivery must not send again: a delivery still waiting for its log row, and
     * a failed one whose record is not finished. Used by the polling thread only.
     */
    private val outcomes = HashMap<Delivery, Outcome>()

    /** Events of unfinished records that are already in the received count. Polling thread only. */
    private val counted = HashSet<String>()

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
        consumer.subscribe(listOf(config.signalsTopic), object : ConsumerRebalanceListener {
            // Also covers lost partitions; runs on the polling thread, inside poll
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                if (partitions.isNotEmpty()) forgetUnfinished()
            }

            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) = Unit
        })
        running.set(true)
        logger.info { "Signal consumer started — topic: ${config.signalsTopic}, group: ${config.consumerGroup}" }

        try {
            while (running.get()) {
                val records = try {
                    consumer.poll(Duration.ofMillis(1000))
                } catch (e: RecordDeserializationException) {
                    assigned = consumer.assignment().isNotEmpty()
                    handleUndeserializable(e)
                    continue
                }
                assigned = consumer.assignment().isNotEmpty()
                if (records.isEmpty) continue

                processBatch(records)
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

    private fun processBatch(records: ConsumerRecords<String, GenericRecord>) {
        // Per partition, the offset of the first record not yet processed
        val next = records.partitions().associateWith { records.records(it).first().offset() }.toMutableMap()
        val deadline = nanoTime() + BATCH_DEADLINE.toNanos()
        // Set when the batch stops early
        var resumeAfter: Duration? = null

        for (record in records) {
            val where = "partition ${record.partition()}, offset ${record.offset()}"
            try {
                processRecord(record, deadline)
            } catch (e: Deferred) {
                logger.warn { "Deferring the signal record at $where and those after it: ${e.message}" }
                resumeAfter = minOf(e.wait, MAX_DEFERRAL_PAUSE)
                break
            } catch (e: Exception) {
                logger.error(e) { "Error processing signal record at $where; it will be redelivered" }
                resumeAfter = REDELIVERY_PAUSE
                break
            }
            next[TopicPartition(record.topic(), record.partition())] = record.offset() + 1
        }

        commit(next)

        if (resumeAfter != null) {
            // The poll position is already past the whole batch. Rewind even if the commit was
            // rejected: records can be returned before the group rejoins and resets the positions.
            next.forEach { (partition, offset) -> rewind(partition, offset) }
            if (!resumeAfter.isZero) pause(resumeAfter)
        }
    }

    /** Commits without ending the consumer loop on failure; a later commit covers these offsets. */
    private fun commit(offsets: Map<TopicPartition, Long>) {
        try {
            consumer.commitSync(offsets.mapValues { OffsetAndMetadata(it.value) })
        } catch (e: CommitFailedException) {
            logger.warn(e) { "Offsets not committed: $offsets" }
            forgetUnfinished()
        } catch (e: RebalanceInProgressException) {
            logger.warn(e) { "Offsets not committed: $offsets" }
        } catch (e: TimeoutException) {
            logger.warn(e) { "Offset commit timed out: $offsets" }
        }
    }

    /**
     * Another instance may take over an unfinished record, which would leave its state here stale.
     * The cost of dropping it is one possible duplicate if a log write was still pending.
     */
    private fun forgetUnfinished() {
        outcomes.clear()
        counted.clear()
    }

    private fun rewind(partition: TopicPartition, offset: Long) {
        // seek throws for a partition that has been revoked
        if (partition in consumer.assignment()) consumer.seek(partition, offset)
    }

    private fun processRecord(record: ConsumerRecord<String, GenericRecord>, deadline: Long) {
        val event = try {
            parse(record.value())
        } catch (e: Exception) {
            logger.error(e) {
                "Skipping unprocessable record at partition ${record.partition()}, offset ${record.offset()}"
            }
            return
        }
        val eventId = event.eventId

        logger.info { "Received signal: ${event.signal} for ${event.symbol} (source=${event.source}, eventId=$eventId)" }
        if (counted.add(eventId)) metrics?.signalsReceived?.increment()

        val approvedUsers = userRepo.findAllByStatus(UserStatus.APPROVED)
        if (approvedUsers.isEmpty()) {
            logger.debug { "No approved users to notify for signal $eventId" }
        }

        for (user in approvedUsers) {
            val delivery = Delivery(eventId, user.id)
            val known = outcomes[delivery]
            if (known != null) {
                if (!known.logged) log(delivery, event, known)
                continue
            }

            // Dedup check — skip if already sent
            if (userRepo.isNotificationSent(eventId, user.id)) {
                logger.debug { "Skipping duplicate notification: eventId=$eventId, userId=${user.id}" }
                continue
            }

            val outcome = when (val result = send(user.telegramId, event.message, deadline)) {
                is SendResult.Delivered -> {
                    metrics?.notificationsSent?.increment()

                    // Track delivery latency
                    val latencyMs = System.currentTimeMillis() - event.timestamp
                    metrics?.deliveryLatency?.record(Duration.ofMillis(latencyMs))

                    logger.debug { "Notification sent to ${user.telegramId} for signal $eventId" }
                    Outcome("SENT")
                }
                // Not the user's fault: keep the record until the bot works again
                is SendResult.ServiceFailure -> error("Telegram refuses the bot: ${result.reason}")
                is SendResult.Permanent, is SendResult.Retryable -> {
                    metrics?.notificationsFailed?.increment()
                    logger.error { "Failed to send notification to ${user.telegramId} for signal $eventId: $result" }
                    Outcome("FAILED")
                }
            }
            outcomes[delivery] = outcome
            log(delivery, event, outcome)
        }

        outcomes.keys.removeAll { it.eventId == eventId }
        counted.remove(eventId)
    }

    private fun log(delivery: Delivery, event: SignalEvent, outcome: Outcome) {
        userRepo.logNotification(delivery.eventId, delivery.userId, event.symbol, event.signal, outcome.status)
        outcome.logged = true
        // A SENT row is enough to recognise the delivery from now on
        if (outcome.status == "SENT") outcomes.remove(delivery)
    }

    /** Reads and formats a record. Throws if the record is one that can never be delivered. */
    private fun parse(value: GenericRecord?): SignalEvent {
        requireNotNull(value) { "Record has no value" }
        fun required(field: String): Any = requireNotNull(value[field]) { "Missing field $field" }

        required("interval")
        required("signalType")
        return SignalEvent(
            eventId = required("eventId").toString(),
            symbol = required("symbol").toString(),
            signal = required("signal").toString(),
            timestamp = required("timestamp") as Long,
            source = value.schema.getField("signalSource")?.let { value["signalSource"]?.toString() } ?: "UNKNOWN",
            message = MessageFormatter.formatSignal(value)
        )
    }

    /**
     * Sends a message, retrying transient failures with doubling delays. Returns the last outcome,
     * or throws [Deferred] if the next attempt or its delay does not fit before [deadline].
     */
    private fun send(telegramId: Long, message: String, deadline: Long): SendResult {
        var backoff = delivery.initialBackoff
        var attempts = 0

        while (true) {
            if (nanoTime() - deadline >= 0) throw Deferred(Duration.ZERO, "the time for this batch is used up")

            val result = telegramBot.sendSignalNotification(telegramId, message)
            attempts++
            if (result != SendResult.Delivered) metrics?.telegramApiErrors?.increment()
            val failure = result as? SendResult.Retryable ?: return result
            if (attempts >= delivery.maxAttempts) return result

            val wait = maxOf(backoff, failure.retryAfter ?: Duration.ZERO)
            // A rate limit often applies to the whole bot, so a long one must not fail this user
            if (wait >= Duration.ofNanos(deadline - nanoTime())) {
                throw Deferred(wait, "retrying ${failure.reason} does not fit in this batch")
            }

            logger.warn { "Send to $telegramId failed (${failure.reason}), retrying in ${wait.toMillis()} ms" }
            pause(wait)
            backoff = backoff.multipliedBy(2)
        }
    }

    /**
     * The deserializer fails both on bad records and when the schema cannot be obtained. A record is
     * skipped only for a failure known to be permanent; anything else is read again.
     */
    private fun handleUndeserializable(e: RecordDeserializationException) {
        val partition = e.topicPartition()
        val where = "partition ${partition.partition()}, offset ${e.offset()}"

        if (isPermanent(e)) {
            logger.error(e) { "Skipping undeserializable record at $where" }
            rewind(partition, e.offset() + 1)
            commit(mapOf(partition to e.offset() + 1))
        } else {
            logger.error(e) { "Cannot deserialize the record at $where; it will be redelivered" }
            rewind(partition, e.offset())
            pause(REDELIVERY_PAUSE)
        }
    }

    private fun isPermanent(e: Throwable): Boolean = generateSequence(e) { it.cause }.any {
        (it is RestClientException && it.errorCode == SCHEMA_NOT_FOUND) ||
            // Shorter than the header that carries the schema id
            it is BufferUnderflowException ||
            it.message == "Unknown magic byte!" ||
            // The schema was obtained and the body does not decode with it
            it.message?.startsWith("Error deserializing Avro message") == true
    }

    /**
     * Returns true if the consumer has been assigned partitions.
     */
    fun hasAssignment(): Boolean = running.get() && assigned

    override fun close() {
        running.set(false)
        logger.info { "Signal consumer shutdown requested" }
    }

    private class SignalEvent(
        val eventId: String,
        val symbol: String,
        val signal: String,
        val timestamp: Long,
        val source: String,
        val message: String
    )

    private data class Delivery(val eventId: String, val userId: Long)

    private class Outcome(val status: String, var logged: Boolean = false)

    /** The batch cannot go on in time; [wait] is how long to stay away before trying again. */
    private class Deferred(val wait: Duration, reason: String) : RuntimeException(reason)
}

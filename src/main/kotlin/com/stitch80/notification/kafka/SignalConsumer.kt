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
import java.sql.SQLException
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicBoolean

private val logger = KotlinLogging.logger {}

/** Longest accepted text field. The columns are TEXT, so this only rejects what cannot be a signal. */
private const val MAX_FIELD_LENGTH = 64

private val UUID_FORMAT = Regex("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

/** Upper bound for the recorded delivery latency. */
private val MAX_LATENCY: Duration = Duration.ofDays(7)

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

    /** Users of an unfinished record who have to wait before the next send. Polling thread only. */
    private val deferrals = HashMap<Delivery, Deferral>()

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
        deferrals.clear()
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
        if (counted.add(eventId)) measure { signalsReceived.increment() }

        try {
            deliver(event, deadline)
        } catch (e: RejectedData) {
            logger.error(e) {
                "Skipping the record at partition ${record.partition()}, offset ${record.offset()}: " +
                    "the database rejects its data"
            }
        }

        outcomes.keys.removeAll { it.eventId == eventId }
        deferrals.keys.removeAll { it.eventId == eventId }
        counted.remove(eventId)
    }

    /**
     * One pass over the approved users. Returns when each has an outcome, and throws [Deferred] if
     * some still have to be sent to.
     */
    private fun deliver(event: SignalEvent, deadline: Long) {
        val eventId = event.eventId
        val approvedUsers = userRepo.findAllByStatus(UserStatus.APPROVED)
        if (approvedUsers.isEmpty()) {
            logger.debug { "No approved users to notify for signal $eventId" }
        }

        // When the first of the waiting users may be tried again
        var nextAttemptAt: Long? = null
        var previousRateLimited = false
        // Set if the previous user was deferred
        var previousDeferral: Deferral? = null

        for (user in approvedUsers) {
            val key = Delivery(eventId, user.id)
            val known = outcomes[key]
            if (known != null) {
                if (!known.logged) log(key, event, known)
                continue
            }

            val waiting = deferrals[key]
            if (waiting != null && nanoTime() - waiting.notBefore < 0) {
                nextAttemptAt = minOf(nextAttemptAt ?: waiting.notBefore, waiting.notBefore)
                continue
            }

            // Dedup check — skip if already sent
            if (storing { userRepo.isNotificationSent(eventId, user.id) }) {
                logger.debug { "Skipping duplicate notification: eventId=$eventId, userId=${user.id}" }
                continue
            }

            // Set if the next attempt for this user does not fit in the batch
            var wait: Duration? = null
            val result = try {
                send(user.telegramId, event.message, deadline)
            } catch (e: Postponed) {
                wait = e.wait
                e.failure
            }

            val rateLimited = result is SendResult.Retryable && result.rateLimited
            if (rateLimited && previousRateLimited) {
                // The limit is on the bot, not on these users, so it does not count against them
                // Due again at once: if the next pass skipped that user, the following one would
                // look like a single limited chat and its count would rise
                previousDeferral?.let {
                    it.count--
                    it.notBefore = nanoTime()
                }
                throw Deferred(maxOf(wait ?: Duration.ZERO, REDELIVERY_PAUSE), "two users in a row are rate limited")
            }
            previousRateLimited = rateLimited
            previousDeferral = null

            // With delivery unknown every further attempt may be a duplicate, so the cap bounds the
            // attempts themselves; a rate limit is known not to have delivered
            val ambiguous = result is SendResult.Ambiguous
            if (wait != null || ambiguous) {
                val deferral = deferrals.getOrPut(key) { Deferral() }
                val allowed = if (ambiguous) delivery.maxDeferrals - 1 else delivery.maxDeferrals
                if (deferral.count < allowed) {
                    val delay = wait
                        ?: minOf(REDELIVERY_PAUSE.multipliedBy(1L shl minOf(deferral.count, 4)), MAX_DEFERRAL_PAUSE)
                    deferral.count++
                    deferral.notBefore = nanoTime() + delay.toNanos()
                    previousDeferral = deferral
                    nextAttemptAt = minOf(nextAttemptAt ?: deferral.notBefore, deferral.notBefore)
                    logger.warn { "Deferring the send to ${user.telegramId} for signal $eventId: $result" }
                    continue
                }
            }

            val outcome = when (result) {
                is SendResult.Delivered -> Outcome("SENT")
                // Not the user's fault: keep the record until the bot works again
                is SendResult.ServiceFailure -> error("Telegram refuses the bot: ${result.reason}")
                is SendResult.Permanent, is SendResult.Retryable, is SendResult.Ambiguous -> Outcome("FAILED")
            }
            // Remembered first: from here on nothing may cause a second send
            outcomes[key] = outcome
            try {
                log(key, event, outcome)
            } finally {
                report(user.telegramId, event, result)
            }
        }

        nextAttemptAt?.let {
            throw Deferred(Duration.ofNanos(maxOf(0, it - nanoTime())), "some users are waiting for a retry delay")
        }
    }

    private fun report(telegramId: Long, event: SignalEvent, result: SendResult) {
        if (result == SendResult.Delivered) {
            measure { notificationsSent.increment() }

            // Track delivery latency
            val latencyMs = (System.currentTimeMillis() - event.timestamp).coerceIn(0, MAX_LATENCY.toMillis())
            measure { deliveryLatency.record(Duration.ofMillis(latencyMs)) }

            logger.debug { "Notification sent to $telegramId for signal ${event.eventId}" }
        } else {
            measure { notificationsFailed.increment() }
            logger.error { "Failed to send notification to $telegramId for signal ${event.eventId}: $result" }
        }
    }

    /** A failing meter must not disturb delivery. */
    private fun measure(update: MetricsServer.() -> Unit) {
        try {
            metrics?.update()
        } catch (e: Exception) {
            logger.warn(e) { "Could not update a metric" }
        }
    }

    /** Runs a statement that carries values of the record; SQLState class 22 means they are invalid. */
    private fun <T> storing(statement: () -> T): T = try {
        statement()
    } catch (e: SQLException) {
        if (e.sqlState?.startsWith("22") == true) throw RejectedData(e)
        throw e
    }

    private fun log(delivery: Delivery, event: SignalEvent, outcome: Outcome) {
        storing {
            userRepo.logNotification(delivery.eventId, delivery.userId, event.symbol, event.signal, outcome.status)
        }
        outcome.logged = true
        // A SENT row is enough to recognise the delivery from now on
        if (outcome.status == "SENT") outcomes.remove(delivery)
    }

    /** Reads and formats a record. Throws if the record is one that can never be delivered. */
    private fun parse(value: GenericRecord?): SignalEvent {
        requireNotNull(value) { "Record has no value" }
        fun required(field: String): Any = requireNotNull(value[field]) { "Missing field $field" }
        // Rejects what the database would refuse on every redelivery
        fun text(field: String): String = required(field).toString().also {
            require(it.isNotBlank() && it.length <= MAX_FIELD_LENGTH && '\u0000' !in it) { "Invalid field $field" }
        }

        text("interval")
        text("signalType")
        val eventId = text("eventId")
        require(UUID_FORMAT.matches(eventId)) { "eventId is not a UUID" }
        val timestamp = required("timestamp") as Long
        // No upper bound: a host clock running behind would make every signal look too new
        require(timestamp > 0) { "Implausible timestamp $timestamp" }
        return SignalEvent(
            eventId = eventId,
            symbol = text("symbol"),
            signal = text("signal"),
            timestamp = timestamp,
            source = value.schema.getField("signalSource")?.let { value["signalSource"]?.toString() } ?: "UNKNOWN",
            message = MessageFormatter.formatSignal(value)
        )
    }

    /**
     * Sends a message, retrying transient failures with doubling delays. Returns a final answer.
     * When the attempts are used up, or the next delay does not fit before [deadline], throws
     * [Postponed] for a rate limit and [Deferred] otherwise. Also throws [Deferred] if no time is
     * left to send at all.
     */
    private fun send(telegramId: Long, message: String, deadline: Long): SendResult {
        var backoff = delivery.initialBackoff
        var attempts = 0

        while (true) {
            if (nanoTime() - deadline >= 0) throw Deferred(Duration.ZERO, "the time for this batch is used up")

            val result = telegramBot.sendSignalNotification(telegramId, message)
            attempts++
            if (result != SendResult.Delivered) measure { telegramApiErrors.increment() }
            val failure = result as? SendResult.Retryable ?: return result

            val wait = maxOf(backoff, failure.retryAfter ?: Duration.ZERO)
            val exhausted = attempts >= delivery.maxAttempts
            if (exhausted || wait >= Duration.ofNanos(deadline - nanoTime())) {
                if (failure.rateLimited) throw Postponed(wait, failure)
                // A timeout, network error or 5xx is not about this chat, so nobody is failed for it
                throw Deferred(
                    if (exhausted) maxOf(REDELIVERY_PAUSE, failure.retryAfter ?: Duration.ZERO) else wait,
                    "Telegram did not accept the message after $attempts attempts: ${failure.reason}"
                )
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

    private class Deferral(var notBefore: Long = 0, var count: Int = 0)

    /** A rate limited user has to wait before the next attempt. */
    private class Postponed(val wait: Duration, val failure: SendResult.Retryable) : RuntimeException()

    private class RejectedData(cause: SQLException) : RuntimeException(cause)

    /** The batch cannot go on in time; [wait] is how long to stay away before trying again. */
    private class Deferred(val wait: Duration, reason: String) : RuntimeException(reason)
}

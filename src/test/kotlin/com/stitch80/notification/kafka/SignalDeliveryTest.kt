package com.stitch80.notification.kafka

import java.net.InetSocketAddress
import com.sun.net.httpserver.HttpServer
import com.github.kotlintelegrambot.bot
import java.util.UUID
import com.github.kotlintelegrambot.entities.ChatId
import com.stitch80.notification.config.DeliveryConfig
import com.stitch80.notification.metrics.MetricsServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.common.errors.RebalanceInProgressException
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import java.net.SocketTimeoutException
import java.io.IOException
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient
import io.confluent.kafka.schemaregistry.avro.AvroSchema
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.clients.consumer.CommitFailedException
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import java.time.Duration
import java.sql.SQLException
import java.net.ConnectException
import org.assertj.core.api.Assertions.assertThat
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.errors.RecordDeserializationException
import com.github.kotlintelegrambot.entities.Message
import com.github.kotlintelegrambot.Bot
import com.github.kotlintelegrambot.types.TelegramBotResult
import com.stitch80.notification.config.KafkaConfig
import com.stitch80.notification.config.TelegramConfig
import com.stitch80.notification.telegram.TelegramBot
import com.stitch80.notification.user.User
import com.stitch80.notification.user.UserRepository
import com.stitch80.notification.user.UserStatus
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import java.time.Instant

class SignalDeliveryTest {

    private val config = KafkaConfig("unused:9092", "http://unused:8081", "signals", "test-group")
    private val partition = TopicPartition("signals", 0)
    private val other = TopicPartition("signals", 1)

    private var commitError: RuntimeException? = null

    private var rebalanceListener: ConsumerRebalanceListener? = null

    private val kafka = object : MockConsumer<String, GenericRecord>(OffsetResetStrategy.LATEST) {
        override fun subscribe(topics: Collection<String>, listener: ConsumerRebalanceListener) {
            rebalanceListener = listener
            super.subscribe(topics, listener)
        }

        override fun commitSync(offsets: Map<TopicPartition, OffsetAndMetadata>) {
            commitError?.let {
                commitError = null
                throw it
            }
            super.commitSync(offsets)
        }
    }.apply { updateEndOffsets(mapOf(partition to 0L, other to 0L)) }

    private val userRepo = mockk<UserRepository>(relaxUnitFun = true) {
        every { findAllByStatus(UserStatus.APPROVED) } returns listOf(user(1))
        every { isNotificationSent(any(), any()) } returns false
    }

    private val api = mockk<Bot>()

    private val telegramBot = TelegramBot(TelegramConfig("unused", emptyList(), 1), userRepo).also { bot ->
        bot.sender = api
    }

    private val pauses = mutableListOf<Duration>()
    private var now = 0L

    private val meters = SimpleMeterRegistry()
    private val apiErrors = meters.counter("errors")
    private val received = meters.counter("received")

    private val metrics = mockk<MetricsServer>(relaxed = true) {
        every { telegramApiErrors } returns apiErrors
        every { signalsReceived } returns received
    }

    private var deliveryConfig = DeliveryConfig()

    private val consumer by lazy {
        SignalConsumer(
            config, userRepo, telegramBot, metrics, deliveryConfig,
            pause = {
                pauses += it
                now += it.toNanos()
            },
            nanoTime = { now }
        ) { kafka }
    }

    private fun uuid(name: String) = UUID.nameUUIDFromBytes(name.toByteArray()).toString()

    private val delivered = TelegramBotResult.Success(mockk<Message>())
    private val serverError = TelegramBotResult.Error.TelegramApi(500, "Internal Server Error")

    private fun telegramReturns(vararg results: TelegramBotResult<Message>) {
        every { api.sendMessage(chatId = any(), text = any()) } returnsMany results.toList()
    }

    private fun committed(of: TopicPartition = partition) = kafka.committed(setOf(of))[of]?.offset()

    /** Each send takes [duration] on the fake clock. */
    private fun telegramTakes(duration: Duration) {
        every { api.sendMessage(chatId = any(), text = any()) } answers {
            now += duration.toNanos()
            delivered
        }
    }

    private fun sends(count: Int) = verify(exactly = count) { api.sendMessage(chatId = any(), text = any()) }

    private fun noFailedRows() = verify(exactly = 0) { userRepo.logNotification(any(), any(), any(), any(), "FAILED") }

    private fun user(id: Long) = User(id, 100 + id, null, null, UserStatus.APPROVED, Instant.EPOCH)

    private val schema = SchemaBuilder.record("SignalEvent").fields()
        .requiredString("eventId")
        .requiredLong("timestamp")
        .requiredString("symbol")
        .requiredString("interval")
        .requiredString("signal")
        .requiredString("signalType")
        .requiredDouble("closePrice")
        .optionalString("slStrategy")
        .optionalDouble("slPrice")
        .optionalDouble("slPct")
        .optionalDouble("tp1Price")
        .optionalDouble("tp2Price")
        .optionalDouble("tp3Price")
        .optionalString("signalSource")
        .endRecord()

    private fun signal(eventId: String): GenericRecord = GenericData.Record(schema).apply {
        put("eventId", eventId)
        put("timestamp", 1_767_225_600_000L)
        put("symbol", "BTCUSDT")
        put("interval", "4h")
        put("signal", "BUY")
        put("signalType", "EMA21_CONFLUENCE")
        put("closePrice", 65000.5)
    }

    private fun add(offset: Long, value: GenericRecord?) =
        kafka.addRecord(ConsumerRecord<String, GenericRecord>("signals", 0, offset, null, value))

    /** Runs one consumer poll per step on this thread, then stops the loop. */
    private fun run(vararg steps: () -> Unit) {
        var completed = 0
        var failure: Throwable? = null
        steps.forEachIndexed { index, step ->
            kafka.schedulePollTask {
                if (index == 0) kafka.rebalance(listOf(partition))
                try {
                    step()
                } catch (e: AssertionError) {
                    failure = e
                } finally {
                    completed++
                }
            }
        }
        kafka.schedulePollTask { consumer.close() }
        consumer.start()
        failure?.let { throw it }
        // a loop that died early would leave the later steps, and their assertions, unrun
        assertThat(completed).isEqualTo(steps.size)
    }

    @Test
    fun `a message rejected by Telegram is logged FAILED, not SENT`() {
        every { api.sendMessage(chatId = any(), text = any()) } returns
            TelegramBotResult.Error.TelegramApi(403, "Forbidden: bot was blocked by the user")

        run({ add(0, signal(uuid("e1"))) })

        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "FAILED") }
        verify(exactly = 0) { userRepo.logNotification(any(), any(), any(), any(), "SENT") }
    }

    @Test
    fun `a transient failure is retried with growing delays until delivered`() {
        telegramReturns(serverError, serverError, delivered)

        run({ add(0, signal(uuid("e1"))) })

        verify(exactly = 3) { api.sendMessage(chatId = any(), text = any()) }
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "SENT") }
        assertThat(pauses).containsExactly(Duration.ofSeconds(1), Duration.ofSeconds(2))
    }

    /** Every attempt of the first pass fails; the record must wait, not fail. */
    private fun assertOutageKeepsRecord(failure: TelegramBotResult<Message>) {
        approved(1)
        telegramReturns(failure, failure, failure, delivered)

        run(
            redeliver,
            {
                assertThat(committed()).isEqualTo(0)
                noFailedRows()
                redeliver()
            },
            { assertThat(committed()).isEqualTo(1) }
        )

        sends(4)
        assertThat(apiErrors.count()).isEqualTo(3.0)
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "SENT") }
        assertThat(pauses).containsExactly(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(5))
    }

    @Test
    fun `fast server errors never fail the user`() =
        assertOutageKeepsRecord(TelegramBotResult.Error.TelegramApi(502, "Bad Gateway"))

    @Test
    fun `connection errors never fail the user`() =
        assertOutageKeepsRecord(TelegramBotResult.Error.Unknown(ConnectException("Connection refused")))

    @Test
    fun `a rate limit that uses up the attempts is deferred, not failed`() =
        assertRateLimitDeferred(TelegramBotResult.Error.TelegramApi(429, "Too Many Requests: retry after 1"))

    private fun assertRateLimitDeferred(limit: TelegramBotResult<Message>) {
        approved(1)
        telegramReturns(limit, limit, limit, delivered)

        run(redeliver, redeliver, { assertThat(committed()).isEqualTo(1) })

        sends(4)
        noFailedRows()
    }

    @Test
    fun `a permanent failure is not retried`() {
        telegramReturns(TelegramBotResult.Error.TelegramApi(400, "Bad Request: chat not found"))

        run({ add(0, signal(uuid("e1"))) })

        verify(exactly = 1) { api.sendMessage(chatId = any(), text = any()) }
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "FAILED") }
        assertThat(pauses).isEmpty()
    }

    @Test
    fun `the retry_after of a rate limit is honoured`() {
        telegramReturns(TelegramBotResult.Error.TelegramApi(429, "Too Many Requests: retry after 7"), delivered)

        run({ add(0, signal(uuid("e1"))) })

        assertThat(pauses).containsExactly(Duration.ofSeconds(7))
    }

    @Test
    fun `an infrastructure failure leaves the record uncommitted and it is redelivered once per user`() {
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } returns listOf(user(1), user(2))
        val sent = mutableSetOf<Pair<String, Long>>()
        var databaseDown = true
        every { userRepo.isNotificationSent(any(), any()) } answers {
            if (databaseDown && firstArg<String>() == uuid("e1") && secondArg<Long>() == 2L) {
                databaseDown = false
                throw SQLException("connection refused")
            }
            firstArg<String>() to secondArg<Long>() in sent
        }
        every { userRepo.logNotification(any(), any(), any(), any(), "SENT") } answers {
            sent += firstArg<String>() to secondArg<Long>()
        }
        telegramReturns(delivered)

        run(
            {
                add(0, signal(uuid("e0")))
                add(1, signal(uuid("e1")))
                add(2, signal(uuid("e2")))
            },
            {
                assertThat(committed()).isEqualTo(1)
                assertThat(kafka.position(partition)).isEqualTo(1)
                add(1, signal(uuid("e1")))
                add(2, signal(uuid("e2")))
            },
            { assertThat(committed()).isEqualTo(3) }
        )

        // three signals, two users, nobody twice
        verify(exactly = 6) { api.sendMessage(chatId = any(), text = any()) }
        assertThat(sent).hasSize(6)
        assertThat(pauses).hasSize(1)
    }

    @Test
    fun `records that can never be processed are skipped`() {
        telegramReturns(delivered)
        val incomplete = signal(uuid("bad")).apply { put("eventId", null) }
        val wrongType = signal(uuid("bad")).apply { put("closePrice", "n/a") }

        run(
            {
                add(0, null)
                add(1, incomplete)
                add(2, wrongType)
                add(3, signal(uuid("e1")))
            },
            { assertThat(committed()).isEqualTo(4) }
        )

        verify(exactly = 1) { api.sendMessage(chatId = any(), text = any()) }
        verify(exactly = 1) { userRepo.logNotification(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `a record that cannot be deserialized is skipped`() {
        telegramReturns(delivered)

        run(
            { throw RecordDeserializationException(partition, 0, "bad bytes", SerializationException("Unknown magic byte!")) },
            {
                assertThat(committed()).isEqualTo(1)
                add(1, signal(uuid("e1")))
            }
        )

        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "SENT") }
    }

    @Test
    fun `a failing log write does not send the message again`() {
        telegramReturns(delivered)
        var failures = 3
        val rows = mutableListOf<String>()
        every { userRepo.logNotification(any(), any(), any(), any(), any()) } answers {
            if (failures-- > 0) throw SQLException("read-only transaction")
            rows += lastArg<String>()
        }
        val redeliver = { add(0, signal(uuid("e1"))) }

        run(
            redeliver, redeliver, redeliver, redeliver,
            { assertThat(committed()).isEqualTo(1) }
        )

        sends(1)
        assertThat(rows).containsExactly("SENT")
    }

    @Test
    fun `attempts are charged to the batch deadline and the rest is redelivered`() {
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } returns (1L..3L).map(::user)
        val sent = mutableSetOf<Long>()
        every { userRepo.isNotificationSent(any(), any()) } answers { secondArg<Long>() in sent }
        every { userRepo.logNotification(any(), any(), any(), any(), "SENT") } answers { sent += secondArg<Long>() }
        telegramTakes(Duration.ofSeconds(45))

        run(
            { add(0, signal(uuid("e1"))) },
            {
                sends(2)
                assertThat(committed()).isEqualTo(0)
                assertThat(kafka.position(partition)).isEqualTo(0)
                add(0, signal(uuid("e1")))
            },
            { assertThat(committed()).isEqualTo(1) }
        )

        sends(3)
        noFailedRows()
    }

    @Test
    fun `records finished before the deadline are committed`() {
        telegramTakes(Duration.ofSeconds(61))

        run(
            {
                add(0, signal(uuid("e1")))
                add(1, signal(uuid("e2")))
            },
            {
                assertThat(committed()).isEqualTo(1)
                assertThat(kafka.position(partition)).isEqualTo(1)
            }
        )

        sends(1)
    }

    @Test
    fun `a retry_after that does not fit in the batch defers the record instead of failing it`() {
        telegramReturns(TelegramBotResult.Error.TelegramApi(429, "Too Many Requests: retry after 90"), delivered)

        run(
            { add(0, signal(uuid("e1"))) },
            {
                assertThat(committed()).isEqualTo(0)
                add(0, signal(uuid("e1")))
            },
            { add(0, signal(uuid("e1"))) },
            { assertThat(committed()).isEqualTo(1) }
        )

        noFailedRows()
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "SENT") }
        assertThat(pauses).containsExactly(Duration.ofSeconds(60), Duration.ofSeconds(30))
    }

    @Test
    fun `permanently failed users are not sent to again when the rest of a record is redelivered`() {
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } returns (1L..2L).map(::user)
        var calls = 0
        every { api.sendMessage(chatId = any(), text = any()) } answers {
            now += Duration.ofSeconds(61).toNanos()
            if (calls++ == 0) TelegramBotResult.Error.TelegramApi(403, "Forbidden: user is deactivated") else delivered
        }

        run({ add(0, signal(uuid("e1"))) }, { add(0, signal(uuid("e1"))) })

        sends(2)
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "FAILED") }
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 2, any(), any(), "SENT") }
    }

    @Test
    fun `a rejected commit does not stop the consumer`() {
        telegramReturns(delivered)
        commitError = CommitFailedException()

        run(
            { add(0, signal(uuid("e1"))) },
            { add(1, signal(uuid("e2"))) },
            { assertThat(committed()).isEqualTo(2) }
        )

        verify(exactly = 1) { userRepo.logNotification(uuid("e2"), 1, "BTCUSDT", "BUY", "SENT") }
    }

    @Test
    fun `a failed record is still rewound when the commit times out`() {
        telegramReturns(delivered)
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } throws SQLException("down") andThen listOf(user(1))
        commitError = TimeoutException("commit timed out")

        run(
            { add(0, signal(uuid("e1"))) },
            {
                assertThat(kafka.position(partition)).isEqualTo(0)
                add(0, signal(uuid("e1")))
            }
        )

        sends(1)
    }

    @Test
    fun `a partition revoked while its record was failing is not rewound`() {
        telegramReturns(delivered)
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } answers {
            kafka.rebalance(emptyList())
            throw SQLException("down")
        } andThen listOf(user(1))

        run(
            { add(0, signal(uuid("e1"))) },
            {
                kafka.rebalance(listOf(partition))
                add(0, signal(uuid("e1")))
            }
        )

        sends(1)
    }

    @Test
    fun `a failure rewinds every partition of the batch`() {
        telegramReturns(delivered)
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } throws SQLException("down") andThen listOf(user(1))

        run(
            {
                kafka.rebalance(listOf(partition, other))
                add(0, signal(uuid("a0")))
                add(1, signal(uuid("a1")))
                kafka.addRecord(ConsumerRecord<String, GenericRecord>("signals", 1, 0, null, signal(uuid("b0"))))
                kafka.addRecord(ConsumerRecord<String, GenericRecord>("signals", 1, 1, null, signal(uuid("b1"))))
            },
            {
                listOf(partition, other).forEach {
                    assertThat(committed(it)).isEqualTo(0)
                    assertThat(kafka.position(it)).isEqualTo(0)
                }
            }
        )

        sends(0)
    }

    @Test
    fun `a rejected bot token keeps the record instead of failing it for every user`() {
        telegramReturns(TelegramBotResult.Error.TelegramApi(401, "Unauthorized"), delivered)

        run(
            { add(0, signal(uuid("e1"))) },
            {
                assertThat(committed()).isEqualTo(0)
                verify(exactly = 0) { userRepo.logNotification(any(), any(), any(), any(), any()) }
                add(0, signal(uuid("e1")))
            },
            { assertThat(committed()).isEqualTo(1) }
        )

        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "SENT") }
    }

    @Test
    fun `readiness is refreshed when a record cannot be deserialized`() {
        var ready = false

        run(
            { throw RecordDeserializationException(partition, 0, "bad bytes", SerializationException("Unknown magic byte!")) },
            { ready = consumer.hasAssignment() }
        )

        assertThat(ready).isTrue()
    }

    private fun assertRewoundAfterRejectedCommit(rejection: RuntimeException) {
        telegramReturns(delivered)
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } throws SQLException("down") andThen listOf(user(1))
        commitError = rejection

        run(
            { add(0, signal(uuid("e1"))) },
            { assertThat(kafka.position(partition)).isEqualTo(0) }
        )
    }

    @Test
    fun `a failed record is rewound when the commit is rejected`() =
        assertRewoundAfterRejectedCommit(CommitFailedException())

    @Test
    fun `a failed record is rewound when the commit meets a rebalance`() =
        assertRewoundAfterRejectedCommit(RebalanceInProgressException("rebalancing"))

    @Test
    fun `every attempt that does not deliver is counted`() {
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } returns (1L..2L).map(::user)
        telegramReturns(
            serverError,
            delivered,
            TelegramBotResult.Error.TelegramApi(403, "Forbidden"),
            TelegramBotResult.Error.TelegramApi(401, "Unauthorized"),
            delivered
        )

        run(
            { add(0, signal(uuid("e1"))) },
            { add(1, signal(uuid("e2"))) }
        )

        assertThat(apiErrors.count()).isEqualTo(3.0)
    }

    @Test
    fun `a redelivered record is counted as received once`() {
        telegramReturns(delivered)
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } throws SQLException("down") andThenThrows
            SQLException("down") andThen listOf(user(1))
        val redeliver = { add(0, signal(uuid("e1"))) }

        run(redeliver, redeliver, redeliver, { add(1, signal(uuid("e2"))) })

        assertThat(received.count()).isEqualTo(2.0)
    }

    /** The log write of a delivery fails; by the time of the redelivery the row has been written elsewhere. */
    private fun assertPendingWriteForgotten(afterFailure: () -> Unit) {
        telegramReturns(delivered)
        var writtenElsewhere = false
        every { userRepo.isNotificationSent(any(), any()) } answers { writtenElsewhere }
        every { userRepo.logNotification(any(), any(), any(), any(), any()) } throws SQLException("down")

        run(
            { add(0, signal(uuid("e1"))) },
            {
                afterFailure()
                writtenElsewhere = true
                add(0, signal(uuid("e1")))
            }
        )

        verify(exactly = 1) { userRepo.logNotification(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `remembered outcomes are dropped when partitions are revoked`() =
        assertPendingWriteForgotten { rebalanceListener?.onPartitionsRevoked(listOf(partition)) }

    @Test
    fun `remembered outcomes are dropped when the commit is rejected`() {
        commitError = CommitFailedException()

        assertPendingWriteForgotten {}
    }

    // ── Records and outcomes that must not be sent twice or block the partition ──

    @Test
    fun `a delivery is recorded even if the metrics fail`() {
        val broken = IllegalStateException("meter")
        every { metrics.signalsReceived } throws broken
        every { metrics.notificationsSent } throws broken
        every { metrics.deliveryLatency } throws broken
        telegramReturns(delivered)

        run(
            { add(0, signal(uuid("e1"))) },
            { add(0, signal(uuid("e1"))) },
            { assertThat(committed()).isEqualTo(1) }
        )

        sends(1)
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, "BTCUSDT", "BUY", "SENT") }
    }

    /** A record with one field replaced is skipped, and the one after it is delivered. */
    private fun assertUnprocessable(field: String, value: Any) {
        telegramReturns(delivered)
        val bad = signal(uuid("bad")).apply { put(field, value) }

        run(
            {
                add(0, bad)
                add(1, signal(uuid("e1")))
            },
            { assertThat(committed()).isEqualTo(2) }
        )

        sends(1)
        verify(exactly = 1) { userRepo.logNotification(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `skips a timestamp that is not positive`() = assertUnprocessable("timestamp", 0L)

    @Test
    fun `delivers a signal dated ahead of the host clock`() {
        telegramReturns(delivered)
        val ahead = System.currentTimeMillis() + Duration.ofDays(2).toMillis()

        run({ add(0, signal(uuid("e1")).apply { put("timestamp", ahead) }) })

        sends(1)
    }

    @Test
    fun `skips an event id that is not a UUID`() = assertUnprocessable("eventId", "1-1-1-1-1")

    @Test
    fun `skips a NUL character in the symbol`() = assertUnprocessable("symbol", "BTC\u0000USDT")

    @Test
    fun `skips a blank signal`() = assertUnprocessable("signal", " ")

    @Test
    fun `skips an oversized symbol`() = assertUnprocessable("symbol", "X".repeat(65))

    @Test
    fun `a record the database rejects as bad data is skipped`() {
        telegramReturns(delivered)
        every { userRepo.isNotificationSent(uuid("bad"), any()) } throws SQLException("invalid byte", "22021")

        run(
            {
                add(0, signal(uuid("bad")))
                add(1, signal(uuid("e1")))
            },
            { assertThat(committed()).isEqualTo(2) }
        )

        sends(1)
        assertThat(pauses).isEmpty()
    }

    @Test
    fun `a lost database connection keeps the record`() {
        telegramReturns(delivered)
        every { userRepo.isNotificationSent(any(), any()) } throws SQLException("connection lost", "08006")

        run(
            { add(0, signal(uuid("e1"))) },
            { assertThat(committed()).isEqualTo(0) }
        )

        sends(0)
    }

    private val rateLimited = TelegramBotResult.Error.TelegramApi(429, "Too Many Requests: retry after 60")

    /** Each chat answers from its own list; the last answer repeats. */
    private fun chatsReturn(vararg answers: Pair<Long, List<TelegramBotResult<Message>>>) {
        answers.forEach { (chat, results) ->
            every { api.sendMessage(chatId = ChatId.fromId(chat), text = any()) } returnsMany results
        }
    }

    private fun sendsTo(chat: Long, count: Int) =
        verify(exactly = count) { api.sendMessage(chatId = ChatId.fromId(chat), text = any()) }

    private fun approved(count: Long) {
        every { userRepo.findAllByStatus(UserStatus.APPROVED) } returns (1L..count).map(::user)
        val sent = mutableSetOf<Pair<String, Long>>()
        every { userRepo.isNotificationSent(any(), any()) } answers { firstArg<String>() to secondArg<Long>() in sent }
        every { userRepo.logNotification(any(), any(), any(), any(), "SENT") } answers {
            sent += firstArg<String>() to secondArg<Long>()
        }
    }

    private val redeliver = { add(0, signal(uuid("e1"))) }

    @Test
    fun `one rate limited chat does not delay the others and is retried later`() {
        approved(3)
        chatsReturn(101L to listOf(rateLimited, delivered), 102L to listOf(delivered), 103L to listOf(delivered))

        run(
            redeliver,
            {
                sendsTo(102, 1)
                sendsTo(103, 1)
                assertThat(committed()).isEqualTo(0)
                redeliver()
            },
            { assertThat(committed()).isEqualTo(1) }
        )

        sendsTo(101, 2)
        sendsTo(102, 1)
        noFailedRows()
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "SENT") }
    }

    @Test
    fun `a chat is not tried again before its wait is over`() {
        approved(2)
        val longLimit = TelegramBotResult.Error.TelegramApi(429, "Too Many Requests: retry after 90")
        chatsReturn(101L to listOf(longLimit, delivered), 102L to listOf(delivered))

        run(redeliver, redeliver, { sendsTo(101, 1); redeliver() }, { assertThat(committed()).isEqualTo(1) })

        sendsTo(101, 2)
        assertThat(pauses).containsExactly(Duration.ofSeconds(60), Duration.ofSeconds(30))
    }

    @Test
    fun `a chat that stays rate limited is marked FAILED after the deferral cap`() {
        deliveryConfig = DeliveryConfig(maxDeferrals = 2)
        approved(2)
        chatsReturn(101L to listOf(rateLimited), 102L to listOf(delivered))

        run(redeliver, redeliver, redeliver, { assertThat(committed()).isEqualTo(1) })

        sendsTo(101, 3)
        sendsTo(102, 1)
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "FAILED") }
    }

    @Test
    fun `two rate limited chats in a row defer the record without failing anyone`() {
        deliveryConfig = DeliveryConfig(maxDeferrals = 1)
        approved(3)
        chatsReturn(101L to listOf(rateLimited), 102L to listOf(rateLimited), 103L to listOf(delivered))

        run(
            redeliver,
            {
                sendsTo(103, 0)
                redeliver()
            },
            redeliver,
            redeliver,
            { assertThat(committed()).isEqualTo(0) }
        )

        sendsTo(103, 0)
        noFailedRows()
    }

    @Test
    fun `connect timeouts never count against the deferral cap`() {
        deliveryConfig = DeliveryConfig(maxDeferrals = 1)
        approved(1)
        var down = true
        every { api.sendMessage(chatId = any(), text = any()) } answers {
            now += Duration.ofSeconds(30).toNanos()
            if (down) TelegramBotResult.Error.Unknown(SocketTimeoutException("Connect timed out")) else delivered
        }

        run(
            redeliver, redeliver, redeliver, redeliver,
            {
                assertThat(committed()).isEqualTo(0)
                down = false
                redeliver()
            },
            { assertThat(committed()).isEqualTo(1) }
        )

        noFailedRows()
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "SENT") }
    }

    /** Sends through the real library to a local server that answers every request with [body]. */
    private fun assertUnreadableReplyCountsAsSent(body: String) {
        var requests = 0
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            requests++
            exchange.requestBody.readBytes()
            val bytes = body.toByteArray()
            exchange.sendResponseHeaders(200, if (bytes.isEmpty()) -1L else bytes.size.toLong())
            exchange.responseBody.use { it.write(bytes) }
        }
        server.start()
        telegramBot.sender = bot {
            token = "test"
            timeout = 0
            apiUrl = "http://127.0.0.1:${server.address.port}/"
        }

        try {
            run(redeliver, redeliver, { assertThat(committed()).isEqualTo(1) })
        } finally {
            server.stop(0)
        }

        assertThat(requests).isEqualTo(1)
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "SENT") }
        noFailedRows()
    }

    @Test
    fun `an accepted reply without a result counts as sent`() = assertUnreadableReplyCountsAsSent("""{"ok":true}""")

    @Test
    fun `an accepted reply with an unexpected field type counts as sent`() =
        assertUnreadableReplyCountsAsSent("""{"ok":true,"result":{"message_id":"abc"}}""")

    @Test
    fun `an accepted reply with an empty body counts as sent`() = assertUnreadableReplyCountsAsSent("")

    @Test
    fun `an accepted reply in HTML counts as sent`() = assertUnreadableReplyCountsAsSent("<html>ok</html>")

    @Test
    fun `a read timeout gets one attempt per pass and fails at the cap`() {
        approved(1)
        telegramReturns(TelegramBotResult.Error.Unknown(SocketTimeoutException("timeout")))

        run(redeliver, redeliver, redeliver, redeliver, redeliver, { assertThat(committed()).isEqualTo(1) })

        sends(5)
        verify(exactly = 1) { userRepo.logNotification(uuid("e1"), 1, any(), any(), "FAILED") }
        assertThat(pauses).containsExactly(*listOf(5L, 10L, 20L, 40L).map(Duration::ofSeconds).toTypedArray())
    }

    @Test
    fun `a lasting bot-wide limit longer than the pause cap fails nobody`() {
        deliveryConfig = DeliveryConfig(maxDeferrals = 2)
        approved(2)
        val long = TelegramBotResult.Error.TelegramApi(429, "Too Many Requests: retry after 300")
        chatsReturn(101L to listOf(long), 102L to listOf(long))

        run(*Array(30) { redeliver }, { assertThat(committed()).isEqualTo(0) })

        noFailedRows()
    }

    @Test
    fun `a bot-wide limit without any delay still pauses before the next pass`() {
        deliveryConfig = DeliveryConfig(initialBackoff = Duration.ZERO)
        approved(2)
        telegramReturns(TelegramBotResult.Error.TelegramApi(429, "Too Many Requests"))

        run(redeliver, {})

        assertThat(pauses.last()).isEqualTo(Duration.ofSeconds(5))
    }

    @Test
    fun `a refused bot does not count against the deferral cap`() {
        deliveryConfig = DeliveryConfig(maxDeferrals = 1)
        approved(1)
        val refused = TelegramBotResult.Error.TelegramApi(401, "Unauthorized")
        chatsReturn(101L to listOf(refused, refused, refused, delivered))

        run(redeliver, redeliver, redeliver, redeliver, { assertThat(committed()).isEqualTo(1) })

        noFailedRows()
    }

    // ── Deserialization failures, as raised by the real deserializer ──

    /** Deserializes [payload] against a registry that fails with [registryError] and fails the poll with the result. */
    private fun pollFails(registryError: Exception?, payload: ByteArray) {
        val registry = mockk<SchemaRegistryClient>(relaxed = true) {
            if (registryError != null) {
                every { getSchemaById(any()) } throws registryError
                every { getSchemaBySubjectAndId(any(), any()) } throws registryError
            } else {
                every { getSchemaById(any()) } returns AvroSchema(schema)
                every { getSchemaBySubjectAndId(any(), any()) } returns AvroSchema(schema)
            }
        }
        val deserializer = KafkaAvroDeserializer(registry, mapOf("schema.registry.url" to "mock://unused"))
        val failure = runCatching { deserializer.deserialize("signals", payload) }.exceptionOrNull() as RuntimeException
        throw RecordDeserializationException(partition, 0, "Error deserializing value", failure)
    }

    /** Magic byte, schema id 1, then an Avro body cut short. */
    private val payload = byteArrayOf(0, 0, 0, 0, 1, 2)

    private fun assertKept(registryError: Exception) {
        telegramReturns(delivered)

        run(
            { pollFails(registryError, payload) },
            {
                assertThat(committed()).isNull()
                assertThat(kafka.position(partition)).isEqualTo(0)
            }
        )

        assertThat(pauses).hasSize(1)
    }

    private fun assertSkipped(registryError: Exception?, bytes: ByteArray = payload) {
        run(
            { pollFails(registryError, bytes) },
            { assertThat(committed()).isEqualTo(1) }
        )

        assertThat(pauses).isEmpty()
    }

    private fun registryRefuses(status: Int, code: Int = status) = RestClientException("refused", status, code)

    @Test
    fun `kept when the registry rejects the credentials`() = assertKept(registryRefuses(401))

    @Test
    fun `kept when the registry rejects the credentials with its own error code`() =
        assertKept(registryRefuses(401, 40101))

    @Test
    fun `kept when the registry forbids access`() = assertKept(registryRefuses(403))

    @Test
    fun `kept when the registry rate limits`() = assertKept(registryRefuses(429))

    @Test
    fun `kept when the registry URL is wrong`() = assertKept(registryRefuses(404))

    @Test
    fun `kept when the registry has a server error`() = assertKept(registryRefuses(500, 50001))

    @Test
    fun `kept when the registry cannot be reached`() = assertKept(ConnectException("Connection refused"))

    @Test
    fun `kept when the registry times out`() = assertKept(SocketTimeoutException("Read timed out"))

    @Test
    fun `kept when the registry answers with something unreadable`() = assertKept(IOException("not JSON"))

    @Test
    fun `skipped when the schema does not exist`() = assertSkipped(registryRefuses(404, 40403))

    @Test
    fun `skipped when the bytes are not Avro framed`() = assertSkipped(null, "plain text".toByteArray())

    @Test
    fun `skipped when the record is shorter than its header`() = assertSkipped(null, byteArrayOf(0, 0))

    @Test
    fun `skipped when the body is truncated`() = assertSkipped(null)

    @Test
    fun `skipped when a length is negative`() = assertSkipped(null, byteArrayOf(0, 0, 0, 0, 1, 1))

    @Test
    fun `skipped when a length is huge`() =
        assertSkipped(null, byteArrayOf(0, 0, 0, 0, 1, -2, -1, -1, -1, 15))

    @Test
    fun `kept when the registry client is in an illegal state`() = assertKept(IllegalStateException("closed"))

    @Test
    fun `kept when the registry client hits a null`() = assertKept(NullPointerException())

    @Test
    fun `kept when the registry client rejects an argument`() = assertKept(IllegalArgumentException("bad URL"))
}

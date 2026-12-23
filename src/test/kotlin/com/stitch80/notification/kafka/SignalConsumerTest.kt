package com.stitch80.notification.kafka

import com.stitch80.notification.config.KafkaConfig
import io.mockk.mockk
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.TopicPartition
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import kotlin.concurrent.thread

class SignalConsumerTest {

    private val config = KafkaConfig("unused:9092", "http://unused:8081", "signals", "test-group")

    private val kafka = MockConsumer<String, GenericRecord>(OffsetResetStrategy.LATEST)

    private val signalConsumer = SignalConsumer(config, mockk(), mockk(), null) { kafka }

    private fun awaitAssignment(expected: Boolean) {
        val deadline = System.currentTimeMillis() + 5_000
        while (signalConsumer.hasAssignment() != expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(10)
        }
        assertThat(signalConsumer.hasAssignment()).isEqualTo(expected)
    }

    @Test
    fun `readiness follows the partition assignment seen by the polling thread`() {
        assertThat(signalConsumer.hasAssignment()).isFalse()
        val partition = TopicPartition("signals", 0)
        kafka.updateEndOffsets(mapOf(partition to 0L))
        kafka.schedulePollTask { kafka.rebalance(listOf(partition)) }
        val polling = thread { signalConsumer.start() }

        try {
            awaitAssignment(true)

            kafka.schedulePollTask { kafka.rebalance(emptyList()) }
            awaitAssignment(false)
        } finally {
            signalConsumer.close()
            polling.join(5_000)
        }

        assertThat(polling.isAlive).isFalse()
        assertThat(kafka.closed()).isTrue()
    }
}

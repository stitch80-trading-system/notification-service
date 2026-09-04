package com.stitch80.notification.metrics

import com.stitch80.notification.config.MetricsConfig
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.binder.jvm.*
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.core.instrument.binder.system.UptimeMetrics
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.cio.*
import io.ktor.server.engine.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import mu.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * Prometheus metrics server exposing application metrics on /metrics endpoint.
 */
class MetricsServer(private val config: MetricsConfig) {
    private var server: ApplicationEngine? = null

    val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)

    // Application metrics
    val signalsReceived: Counter = registry.counter("notification.signals.received.total")
    val notificationsSent: Counter = registry.counter("notification.sent.total", "status", "sent")
    val notificationsFailed: Counter = registry.counter("notification.sent.total", "status", "failed")
    val deliveryLatency: Timer = registry.timer("notification.delivery.latency.seconds")
    val telegramApiErrors: Counter = registry.counter("notification.telegram.api.errors.total")

    init {
        // JVM binders
        JvmMemoryMetrics().bindTo(registry)       // heap + non-heap pools
        JvmGcMetrics().bindTo(registry)           // GC pause duration + count
        JvmHeapPressureMetrics().bindTo(registry) // GC overhead ratio
        JvmThreadMetrics().bindTo(registry)       // live, daemon, peak threads
        ClassLoaderMetrics().bindTo(registry)     // loaded / unloaded classes

        // System binders
        ProcessorMetrics().bindTo(registry)       // process CPU usage, system CPU usage
        UptimeMetrics().bindTo(registry)          // process uptime + start time
    }

    fun start() {
        if (!config.enabled) {
            logger.info { "Metrics server disabled" }
            return
        }

        try {
            server = embeddedServer(CIO, port = config.port) {
                routing {
                    get("/metrics") {
                        call.respondText(
                            registry.scrape(),
                            ContentType.parse("text/plain; version=0.0.4"),
                            HttpStatusCode.OK
                        )
                    }
                }
            }.start(wait = false)

            logger.info { "Metrics server started on port ${config.port}" }
        } catch (e: Exception) {
            logger.warn(e) { "Failed to start metrics server on port ${config.port}. Continuing without metrics endpoint." }
        }
    }

    fun stop() {
        server?.stop(1000, 2000)
        logger.info { "Metrics server stopped" }
    }
}

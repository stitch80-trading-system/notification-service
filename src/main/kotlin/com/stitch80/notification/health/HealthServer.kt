package com.stitch80.notification.health

import com.stitch80.notification.config.HealthConfig
import com.stitch80.notification.kafka.SignalConsumer
import com.stitch80.notification.user.UserRepository
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.cio.*
import io.ktor.server.engine.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import mu.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * Minimal Ktor CIO health endpoint.
 *
 * GET /health   → 200 if DB is reachable, 503 otherwise
 * GET /ready    → 200 if consumer has partitions assigned, 503 otherwise
 */
class HealthServer(
    private val config: HealthConfig,
    private val userRepo: UserRepository,
    private val consumer: SignalConsumer
) {
    private var server: ApplicationEngine? = null

    fun start() {
        try {
            server = embeddedServer(CIO, port = config.port) {
                routing {
                    get("/health") {
                        if (userRepo.isHealthy()) {
                            call.respondText(
                                """{"status":"UP"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.OK
                            )
                        } else {
                            call.respondText(
                                """{"status":"DOWN","reason":"database unreachable"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.ServiceUnavailable
                            )
                        }
                    }

                    get("/ready") {
                        if (consumer.hasAssignment()) {
                            call.respondText(
                                """{"status":"READY"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.OK
                            )
                        } else {
                            call.respondText(
                                """{"status":"NOT_READY","reason":"consumer not assigned"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.ServiceUnavailable
                            )
                        }
                    }
                }
            }.start(wait = false)

            logger.info { "Health server started on port ${config.port}" }
        } catch (e: Exception) {
            logger.warn(e) { "Failed to start health server on port ${config.port}. Continuing without health endpoint." }
        }
    }

    fun stop() {
        server?.stop(1000, 2000)
        logger.info { "Health server stopped" }
    }
}

plugins {
    alias(libs.plugins.kotlin.jvm)
    application
}

group = "com.stitch80"
version = "1.0.0-SNAPSHOT"

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
    maven("https://jitpack.io")
}

// Force Kafka client version — Confluent 7.6.0 transitively pulls kafka-clients:7.6.0-ccs
configurations.all {
    resolutionStrategy {
        force("org.apache.kafka:kafka-clients:3.9.1")
    }
}

dependencies {
    // Kafka consumer + Avro deserialization
    implementation(libs.kafka.clients)
    implementation(libs.avro)
    implementation(libs.confluent.avro.serializer)

    // Serialization
    implementation(libs.jackson.kotlin)
    implementation(libs.jackson.databind)

    // Configuration
    implementation(libs.typesafe.config)

    // Logging
    implementation(libs.logback)
    implementation(libs.kotlin.logging)

    // Coroutines
    implementation(libs.coroutines.core)

    // Metrics
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.prometheus)

    // Health + metrics endpoints (minimal Ktor)
    implementation(libs.ktor.server.core)
    implementation(libs.ktor.server.cio)

    // Telegram bot
    implementation(libs.telegram.bot)

    // Database
    implementation(libs.hikari)
    implementation(libs.postgresql)

    // Testing
    testImplementation(libs.junit.api)
    testImplementation(libs.mockk)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.engine)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass.set("com.stitch80.notification.MainKt")

    // Signal consumer + Telegram long-poll + a 5-connection Hikari pool.
    // Override without rebuilding: JAVA_OPTS="-Xmx512m" bin/notification-service
    applicationDefaultJvmArgs = listOf(
        "-Xmx256m",
        "-XX:MaxMetaspaceSize=192m"
    )
}

tasks.withType<Test> {
    useJUnitPlatform()
    // MessageFormatter uses the default locale for number separators
    systemProperty("user.language", "en")
    systemProperty("user.country", "US")
}
